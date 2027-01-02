//! The time that key expiry is based on.

#[cfg(test)]
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Tells the time since the Unix epoch. It is monotonic: the system time is read
/// only once, so later changes to it have no effect.
pub enum Clock {
    Monotonic {
        /// The system time at `started`. Redis rejects expiry times based on
        /// Unix time, so starting from it gives the same limits.
        offset: Duration,
        started: Instant,
    },
    /// Stands still except when a test moves it.
    #[cfg(test)]
    Manual(Mutex<Duration>),
}

impl Default for Clock {
    fn default() -> Self {
        Self::Monotonic {
            offset: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default(),
            started: Instant::now(),
        }
    }
}

impl Clock {
    pub fn now(&self) -> Duration {
        match self {
            Self::Monotonic { offset, started } => offset.saturating_add(started.elapsed()),
            #[cfg(test)]
            Self::Manual(now) => *now.lock().unwrap_or_else(PoisonError::into_inner),
        }
    }

    /// Moves a manual clock forward.
    #[cfg(test)]
    pub fn advance(&self, duration: Duration) {
        let Self::Manual(now) = self else {
            panic!("only a manual clock can be moved");
        };
        *now.lock().unwrap_or_else(PoisonError::into_inner) += duration;
    }
}

#[cfg(test)]
mod tests {
    use std::thread;

    use super::*;

    #[test]
    fn the_default_clock_runs() {
        let clock = Clock::default();
        let before = clock.now();
        assert!(before > Duration::ZERO);
        // A slow machine can only make this longer.
        thread::sleep(Duration::from_millis(5));
        assert!(clock.now() - before >= Duration::from_millis(5));
    }
}
