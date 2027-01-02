//! The key-value store that all connections of a server share.

use std::collections::BTreeMap;
use std::collections::hash_map::{self, HashMap};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use crate::clock::Clock;

/// The most expired keys that [`Store::remove_expired`] removes at a time.
const EXPIRED_BATCH: usize = 128;

/// The most expired keys that [`Store::set`] removes. It adds at most one, so
/// expired keys cannot pile up however fast clients add them.
const EXPIRED_PER_SET: usize = 2;

/// Maps keys to values, which can have a time to live. Each method is atomic.
///
/// From the moment its time passes, a key does not exist for any method. It
/// keeps using memory until a method next touches it or it is found by
/// [`Self::remove_expired`], which the server calls regularly. [`Self::set`]
/// also removes a few expired keys.
///
/// Values are shared, not copied, and replaced or removed ones are freed only
/// after the lock is released, so the size of a value does not affect how long
/// the lock is held.
#[derive(Default)]
pub struct Store {
    entries: Mutex<Entries>,
    clock: Clock,
}

#[derive(Default)]
struct Entries {
    map: HashMap<Arc<[u8]>, Entry>,
    expirations: Expirations,
}

struct Entry {
    value: Arc<Vec<u8>>,
    /// Its place in [`Entries::expirations`] if it has a time to live.
    expiration: Option<Expiration>,
}

impl Entry {
    fn is_expired(&self, now: Duration) -> bool {
        self.expiration.is_some_and(|it| it.deadline <= now)
    }
}

/// When a key expires. Ordered by time.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Expiration {
    /// The time on the store's clock from which the key does not exist.
    deadline: Duration,
    /// Distinguishes keys that expire at the same time.
    id: u64,
}

/// The keys that have a time to live, each exactly once, soonest first. They
/// share their bytes with the keys of the map.
#[derive(Default)]
struct Expirations {
    keys: BTreeMap<Expiration, Arc<[u8]>>,
    next_id: u64,
}

impl Expirations {
    fn add(&mut self, deadline: Duration, key: &Arc<[u8]>) -> Expiration {
        let id = self.next_id;
        self.next_id += 1;
        let expiration = Expiration { deadline, id };
        self.keys.insert(expiration, Arc::clone(key));
        expiration
    }

    fn remove(&mut self, expiration: Option<Expiration>) {
        if let Some(expiration) = expiration {
            self.keys.remove(&expiration);
        }
    }

    /// Returns the key that expires first if it has expired.
    fn first_expired(&self, now: Duration) -> Option<&Arc<[u8]>> {
        let (expiration, key) = self.keys.first_key_value()?;
        (expiration.deadline <= now).then_some(key)
    }
}

/// A time to live ends too far in the future to represent.
#[derive(Debug, PartialEq, Eq)]
pub struct TtlTooLong;

impl Store {
    /// Stores `value`, replacing any existing one and its time to live. Changes
    /// nothing if it fails, which it never does without a `ttl`.
    pub fn set(
        &self,
        key: Vec<u8>,
        value: Arc<Vec<u8>>,
        ttl: Option<Duration>,
    ) -> Result<(), TtlTooLong> {
        // Copies the key, so this comes before locking.
        let key = key.into();
        let mut entries = self.lock();
        let deadline = ttl.map(|ttl| entries.deadline(ttl)).transpose()?;
        let replaced = entries.insert(&key, value, deadline);
        entries.remove_expired(EXPIRED_PER_SET);
        // Release the lock before freeing the replaced value.
        drop(entries);
        drop(replaced);
        Ok(())
    }

    pub fn get(&self, key: &[u8]) -> Option<Arc<Vec<u8>>> {
        self.lock().get(key).map(|entry| entry.value.clone())
    }

    /// Removes `keys` and returns how many of them existed. A repeated key
    /// counts once.
    pub fn remove(&self, keys: &[Vec<u8>]) -> usize {
        let mut entries = self.lock();
        keys.iter().filter(|key| entries.remove(key)).count()
    }

    /// Returns how many of `keys` exist. A repeated key counts each time.
    pub fn count(&self, keys: &[Vec<u8>]) -> usize {
        let mut entries = self.lock();
        keys.iter().filter(|key| entries.get(key).is_some()).count()
    }

    /// Sets the time to live of `key`, replacing any existing one. Returns
    /// whether the key exists. Fails even for a missing key if `ttl` is too long.
    pub fn expire(&self, key: &[u8], ttl: Duration) -> Result<bool, TtlTooLong> {
        let mut entries = self.lock();
        let deadline = entries.deadline(ttl)?;
        Ok(entries.set_deadline(key, deadline))
    }

    /// Returns the remaining time to live of `key`: `None` if the key does not
    /// exist, and `Some(None)` if it does not expire.
    pub fn ttl(&self, key: &[u8]) -> Option<Option<Duration>> {
        let mut entries = self.lock();
        let now = entries.now;
        let expiration = entries.get(key)?.expiration;
        Some(expiration.map(|it| it.deadline.saturating_sub(now)))
    }

    /// Removes the time to live of `key`. Returns whether it had one.
    pub fn persist(&self, key: &[u8]) -> bool {
        let mut entries = self.lock();
        let expiration = entries.get(key).and_then(|entry| entry.expiration.take());
        entries.entries.expirations.remove(expiration);
        expiration.is_some()
    }

    /// Removes a limited number of expired keys, so that the lock is not held
    /// for long. Returns whether there may be more.
    pub fn remove_expired(&self) -> bool {
        self.lock().remove_expired(EXPIRED_BATCH) == EXPIRED_BATCH
    }

    fn lock(&self) -> LockedEntries<'_> {
        // No method leaves the entries half changed, so they are usable even if
        // a thread panicked while holding the lock.
        let entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        LockedEntries {
            entries,
            // Read after locking, so that time never goes back from one holder
            // of the lock to the next.
            now: self.clock.now(),
            removed: Vec::new(),
        }
    }
}

/// The entries while they are locked, as they are at one moment.
///
/// Fields are dropped in order, so `removed` must come after the lock.
struct LockedEntries<'a> {
    entries: MutexGuard<'a, Entries>,
    now: Duration,
    /// What was removed, kept to be freed after the lock is released.
    removed: Vec<(Arc<[u8]>, Entry)>,
}

impl LockedEntries<'_> {
    /// Returns the entry of `key` if it exists, and removes it if it has expired.
    fn get(&mut self, key: &[u8]) -> Option<&mut Entry> {
        if self.entries.map.get(key)?.is_expired(self.now) {
            self.remove(key);
            return None;
        }
        self.entries.map.get_mut(key)
    }

    /// Stores `value` and returns the entry it replaces, which may have expired.
    /// `key` is borrowed so that the caller frees it after releasing the lock.
    fn insert(
        &mut self,
        key: &Arc<[u8]>,
        value: Arc<Vec<u8>>,
        deadline: Option<Duration>,
    ) -> Option<Entry> {
        let Entries { map, expirations } = &mut *self.entries;
        match map.entry(Arc::clone(key)) {
            hash_map::Entry::Occupied(mut occupied) => {
                expirations.remove(occupied.get().expiration);
                // The map keeps the key it has, so share that one.
                let expiration = deadline.map(|it| expirations.add(it, occupied.key()));
                Some(occupied.insert(Entry { value, expiration }))
            }
            hash_map::Entry::Vacant(vacant) => {
                let expiration = deadline.map(|it| expirations.add(it, key));
                vacant.insert(Entry { value, expiration });
                None
            }
        }
    }

    /// Makes `key` expire at `deadline` only. Returns whether it exists.
    fn set_deadline(&mut self, key: &[u8], deadline: Duration) -> bool {
        let Some(entry) = self.get(key) else {
            return false;
        };
        let old = entry.expiration.take();
        let Entries { map, expirations } = &mut *self.entries;
        expirations.remove(old);
        let new = map
            .get_key_value(key)
            .map(|(key, _)| expirations.add(deadline, key));
        if let Some(entry) = map.get_mut(key) {
            entry.expiration = new;
        }
        true
    }

    /// Removes `key` and returns whether it existed.
    fn remove(&mut self, key: &[u8]) -> bool {
        let Some(removed) = self.entries.map.remove_entry(key) else {
            return false;
        };
        self.entries.expirations.remove(removed.1.expiration);
        let existed = !removed.1.is_expired(self.now);
        self.removed.push(removed);
        existed
    }

    /// Removes up to `max` expired keys and returns how many it removed.
    fn remove_expired(&mut self, max: usize) -> usize {
        for count in 0..max {
            let Some(key) = self.entries.expirations.first_expired(self.now) else {
                return count;
            };
            let key = Arc::clone(key);
            self.remove(&key);
        }
        max
    }

    /// Returns when a time to live that starts now ends. As in Redis, that must
    /// fit in an `i64` as Unix time in milliseconds.
    fn deadline(&self, ttl: Duration) -> Result<Duration, TtlTooLong> {
        self.now
            .checked_add(ttl)
            .filter(|deadline| i64::try_from(deadline.as_millis()).is_ok())
            .ok_or(TtlTooLong)
    }
}

#[cfg(test)]
impl Store {
    /// Returns a store whose clock shows `now` and only moves with
    /// [`Self::advance`].
    pub fn with_manual_clock(now: Duration) -> Self {
        Self {
            entries: Mutex::default(),
            clock: Clock::Manual(Mutex::new(now)),
        }
    }

    pub fn advance(&self, duration: Duration) {
        self.clock.advance(duration);
    }

    /// Returns how many keys use memory, including expired ones, after checking
    /// that exactly those with a time to live are in the expirations.
    #[track_caller]
    pub fn stored_keys(&self) -> usize {
        let locked = self.lock();
        let Entries { map, expirations } = &*locked.entries;
        let mut expiring = 0;
        for (key, entry) in map {
            if let Some(expiration) = entry.expiration {
                expiring += 1;
                // The same allocation, not just the same bytes.
                let listed = expirations.keys.get(&expiration);
                assert!(listed.is_some_and(|listed| Arc::ptr_eq(listed, key)));
            }
        }
        assert_eq!(expirations.keys.len(), expiring);
        map.len()
    }
}

#[cfg(test)]
mod tests {
    use std::thread;

    use super::*;

    #[test]
    fn values_are_shared_and_freed_when_replaced_or_removed() {
        let store = Store::default();
        let first = Arc::new(b"first".to_vec());
        store.set(b"key".to_vec(), first.clone(), None).unwrap();
        assert!(Arc::ptr_eq(&store.get(b"key").unwrap(), &first));
        assert_eq!(Arc::strong_count(&first), 2);

        let second = Arc::new(b"second".to_vec());
        store.set(b"key".to_vec(), second.clone(), None).unwrap();
        assert_eq!(Arc::strong_count(&first), 1);

        assert_eq!(store.remove(&[b"key".to_vec()]), 1);
        assert_eq!(Arc::strong_count(&second), 1);
    }

    #[test]
    fn removing_several_keys_is_atomic() {
        const KEYS: usize = 100;
        let store = Store::default();
        let keys: Vec<_> = (0..KEYS).map(|i| i.to_string().into_bytes()).collect();
        for _ in 0..200 {
            for key in &keys {
                store.set(key.clone(), Arc::default(), None).unwrap();
            }
            thread::scope(|scope| {
                let removers = [(); 2].map(|()| scope.spawn(|| store.remove(&keys)));
                let count = store.count(&keys);
                assert!(count == 0 || count == KEYS, "{count}");
                let mut removed = removers.map(|remover| remover.join().unwrap());
                removed.sort();
                assert_eq!(removed, [0, KEYS]);
            });
        }
    }

    #[test]
    fn expired_values_are_freed_when_touched() {
        let key = || b"key".to_vec();
        let touches: [fn(&Store); 6] = [
            |store| assert_eq!(store.get(b"key"), None),
            |store| assert_eq!(store.count(&[b"key".to_vec()]), 0),
            |store| assert_eq!(store.remove(&[b"key".to_vec()]), 0),
            |store| assert_eq!(store.ttl(b"key"), None),
            |store| assert!(!store.persist(b"key")),
            |store| assert_eq!(store.expire(b"key", Duration::from_secs(1)), Ok(false)),
        ];
        for (i, touch) in touches.iter().enumerate() {
            let store = Store::with_manual_clock(Duration::ZERO);
            let value = Arc::new(b"value".to_vec());
            let ttl = Duration::from_nanos(10);
            store.set(key(), value.clone(), Some(ttl)).unwrap();
            store.advance(Duration::from_nanos(9));
            assert_eq!(store.ttl(b"key"), Some(Some(Duration::from_nanos(1))));
            store.advance(Duration::from_nanos(1));
            touch(&store);
            assert_eq!(Arc::strong_count(&value), 1, "{i}");
        }
    }

    #[test]
    fn several_keys_expire_together() {
        const KEYS: usize = 100;
        let keys: Vec<_> = (0..KEYS).map(|i| i.to_string().into_bytes()).collect();
        for _ in 0..200 {
            let store = Store::with_manual_clock(Duration::ZERO);
            let ttl = Duration::from_secs(1);
            for key in &keys {
                store.set(key.clone(), Arc::default(), Some(ttl)).unwrap();
            }
            thread::scope(|scope| {
                scope.spawn(|| store.advance(ttl));
                let count = store.count(&keys);
                assert!(count == 0 || count == KEYS, "{count}");
            });
            assert_eq!(store.remove(&keys), 0);
        }
    }

    const SECOND: Duration = Duration::from_secs(1);

    fn numbered_key(i: usize) -> Vec<u8> {
        i.to_string().into_bytes()
    }

    #[test]
    fn expired_keys_are_removed_in_batches_without_being_touched() {
        const KEYS: usize = 2 * EXPIRED_BATCH + 1;
        let store = Store::with_manual_clock(Duration::ZERO);
        let value = Arc::new(b"value".to_vec());
        for i in 0..KEYS {
            store
                .set(numbered_key(i), value.clone(), Some(SECOND))
                .unwrap();
        }
        store.advance(SECOND - Duration::from_nanos(1));
        assert!(!store.remove_expired());
        assert_eq!(store.stored_keys(), KEYS);

        store.advance(Duration::from_nanos(1));
        for (more, left) in [(true, KEYS - EXPIRED_BATCH), (true, 1), (false, 0)] {
            assert_eq!(store.remove_expired(), more);
            assert_eq!(store.stored_keys(), left);
            assert_eq!(Arc::strong_count(&value), 1 + left);
        }
        assert!(!store.remove_expired());
    }

    #[test]
    fn only_expired_keys_are_removed() {
        let store = Store::with_manual_clock(Duration::ZERO);
        let set = |key: &str, ttl: Option<u32>| {
            let ttl = ttl.map(|seconds| SECOND * seconds);
            store.set(key.into(), Arc::default(), ttl).unwrap();
        };
        set("plain", None);
        set("later", Some(20));
        for key in [
            "persisted",
            "overwritten",
            "extended",
            "set to later",
            "deleted",
            "recreated",
            "expired",
        ] {
            set(key, Some(10));
        }
        for key in ["shortened", "set to sooner"] {
            set(key, Some(20));
        }
        set("given an expiry", None);

        assert!(store.persist(b"persisted"));
        set("overwritten", None);
        assert_eq!(store.expire(b"extended", SECOND * 20), Ok(true));
        set("set to later", Some(20));
        assert_eq!(store.remove(&[b"deleted".to_vec()]), 1);
        assert_eq!(store.remove(&[b"recreated".to_vec()]), 1);
        set("recreated", None);
        assert_eq!(store.expire(b"shortened", SECOND * 10), Ok(true));
        set("set to sooner", Some(10));
        assert_eq!(store.expire(b"given an expiry", SECOND * 10), Ok(true));
        assert_eq!(store.stored_keys(), 11);

        let exists = |key: &&str| store.count(&[key.as_bytes().to_vec()]) == 1;
        store.advance(SECOND * 10);
        assert!(!store.remove_expired());
        assert_eq!(store.stored_keys(), 7);
        let forever = ["plain", "persisted", "overwritten", "recreated"];
        assert!(forever.iter().all(exists));
        assert!(["later", "extended", "set to later"].iter().all(exists));

        store.advance(SECOND * 10);
        assert!(!store.remove_expired());
        assert_eq!(store.stored_keys(), 4);
        assert!(forever.iter().all(exists));
    }

    #[test]
    fn changing_an_expiry_repeatedly_does_not_use_more_memory() {
        let store = Store::with_manual_clock(Duration::ZERO);
        for i in 1..1_000 {
            let ttl = SECOND * i;
            store
                .set(b"key".to_vec(), Arc::default(), Some(ttl))
                .unwrap();
            assert_eq!(store.expire(b"key", ttl * 2), Ok(true));
            assert_eq!(store.expire(b"key", ttl), Ok(true));
            // Also checks that there is only one expiration.
            assert_eq!(store.stored_keys(), 1);
        }
        assert!(store.persist(b"key"));
        assert_eq!(store.stored_keys(), 1);
    }

    #[test]
    fn setting_keys_keeps_up_with_expiry() {
        let store = Store::with_manual_clock(Duration::ZERO);
        for i in 0..1_000 {
            store
                .set(numbered_key(i), Arc::default(), Some(SECOND))
                .unwrap();
        }
        store.advance(SECOND);
        for i in 1_000..2_000 {
            store
                .set(numbered_key(i), Arc::default(), Some(SECOND))
                .unwrap();
        }
        assert_eq!(store.stored_keys(), 1_000);
        assert_eq!(store.count(&[numbered_key(1_000), numbered_key(1_999)]), 2);
    }
}
