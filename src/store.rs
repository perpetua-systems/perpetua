//! The key-value store that all connections of a server share.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use crate::clock::Clock;

/// Maps keys to values, which can have a time to live. Each method is atomic.
///
/// From the moment its time passes, a key does not exist for any method. It
/// keeps using memory until a method next touches it.
///
/// Values are shared, not copied, and replaced or removed ones are freed only
/// after the lock is released, so the size of a value does not affect how long
/// the lock is held.
#[derive(Default)]
pub struct Store {
    entries: Mutex<Entries>,
    clock: Clock,
}

type Entries = HashMap<Vec<u8>, Entry>;

struct Entry {
    value: Arc<Vec<u8>>,
    /// The time on the store's clock from which the key does not exist.
    deadline: Option<Duration>,
}

impl Entry {
    fn is_expired(&self, now: Duration) -> bool {
        self.deadline.is_some_and(|deadline| deadline <= now)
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
        let mut entries = self.lock();
        let deadline = ttl.map(|ttl| entries.deadline(ttl)).transpose()?;
        let replaced = entries.map.insert(key, Entry { value, deadline });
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
        let entry = entries.get(key);
        Ok(entry.map(|entry| entry.deadline = Some(deadline)).is_some())
    }

    /// Returns the remaining time to live of `key`: `None` if the key does not
    /// exist, and `Some(None)` if it does not expire.
    pub fn ttl(&self, key: &[u8]) -> Option<Option<Duration>> {
        let mut entries = self.lock();
        let now = entries.now;
        let deadline = entries.get(key)?.deadline;
        Some(deadline.map(|deadline| deadline.saturating_sub(now)))
    }

    /// Removes the time to live of `key`. Returns whether it had one.
    pub fn persist(&self, key: &[u8]) -> bool {
        let mut entries = self.lock();
        let entry = entries.get(key);
        entry.and_then(|entry| entry.deadline.take()).is_some()
    }

    fn lock(&self) -> LockedEntries<'_> {
        // No method leaves the map half changed, so it is usable even if a
        // thread panicked while holding the lock.
        let map = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        LockedEntries {
            map,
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
    map: MutexGuard<'a, Entries>,
    now: Duration,
    /// What was removed, kept to be freed after the lock is released.
    removed: Vec<(Vec<u8>, Entry)>,
}

impl LockedEntries<'_> {
    /// Returns the entry of `key` if it exists, and removes it if it has expired.
    fn get(&mut self, key: &[u8]) -> Option<&mut Entry> {
        if self.map.get(key)?.is_expired(self.now) {
            self.remove(key);
            return None;
        }
        self.map.get_mut(key)
    }

    /// Removes `key` and returns whether it existed.
    fn remove(&mut self, key: &[u8]) -> bool {
        let Some(removed) = self.map.remove_entry(key) else {
            return false;
        };
        let existed = !removed.1.is_expired(self.now);
        self.removed.push(removed);
        existed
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
}
