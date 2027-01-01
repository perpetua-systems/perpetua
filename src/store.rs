//! The key-value store that all connections of a server share.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// Maps keys to values. Each method is atomic.
///
/// Values are shared, not copied, and replaced or removed ones are freed only
/// after the lock is released, so the size of a value does not affect how long
/// the lock is held.
#[derive(Default)]
pub struct Store {
    entries: Mutex<Entries>,
}

type Entries = HashMap<Vec<u8>, Arc<Vec<u8>>>;

impl Store {
    /// Stores `value`, replacing any existing one.
    pub fn set(&self, key: Vec<u8>, value: Arc<Vec<u8>>) {
        // Bound to a variable so that it outlives the lock, which is released
        // at the end of this statement.
        let _replaced = self.lock().insert(key, value);
    }

    pub fn get(&self, key: &[u8]) -> Option<Arc<Vec<u8>>> {
        self.lock().get(key).cloned()
    }

    /// Removes `keys` and returns how many of them existed. A repeated key
    /// counts once.
    pub fn remove(&self, keys: &[Vec<u8>]) -> usize {
        // Declared before the lock, so that it is dropped after it.
        let mut removed = Vec::new();
        let mut entries = self.lock();
        removed.extend(keys.iter().filter_map(|key| entries.remove_entry(key)));
        removed.len()
    }

    /// Returns how many of `keys` exist. A repeated key counts each time.
    pub fn count(&self, keys: &[Vec<u8>]) -> usize {
        let entries = self.lock();
        keys.iter().filter(|key| entries.contains_key(*key)).count()
    }

    fn lock(&self) -> MutexGuard<'_, Entries> {
        // No method leaves the map half changed, so it is usable even if a
        // thread panicked while holding the lock.
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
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
        store.set(b"key".to_vec(), first.clone());
        assert!(Arc::ptr_eq(&store.get(b"key").unwrap(), &first));
        assert_eq!(Arc::strong_count(&first), 2);

        let second = Arc::new(b"second".to_vec());
        store.set(b"key".to_vec(), second.clone());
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
                store.set(key.clone(), Arc::default());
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
}
