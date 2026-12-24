// Copyright 2026 OPPO.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::sync::{Arc, Condvar, Mutex};

pub struct InflightLimiter {
    available: Mutex<usize>,
    cond: Condvar,
}

pub struct InflightPermit {
    limiter: Arc<InflightLimiter>,
}

impl InflightLimiter {
    pub fn new(permits: usize) -> Arc<Self> {
        assert!(
            permits > 0,
            "inflight permit count must be greater than zero"
        );
        Arc::new(Self {
            available: Mutex::new(permits),
            cond: Condvar::new(),
        })
    }

    pub fn acquire(self: &Arc<Self>) -> InflightPermit {
        let mut available = self.available.lock().unwrap();
        while *available == 0 {
            available = self.cond.wait(available).unwrap();
        }
        *available -= 1;
        InflightPermit {
            limiter: Arc::clone(self),
        }
    }

    #[cfg(test)]
    fn available(&self) -> usize {
        *self.available.lock().unwrap()
    }
}

impl Drop for InflightPermit {
    fn drop(&mut self) {
        let mut available = self.limiter.available.lock().unwrap();
        *available += 1;
        self.limiter.cond.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use super::InflightLimiter;
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    const TIMEOUT: Duration = Duration::from_secs(5);

    #[test]
    fn blocks_until_a_permit_is_released() {
        let limiter = InflightLimiter::new(1);
        let permit = limiter.acquire();
        assert_eq!(limiter.available(), 0);

        let (started_tx, started_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let waiter = limiter.clone();
        thread::spawn(move || {
            started_tx.send(()).unwrap();
            let _permit = waiter.acquire();
            done_tx.send(()).unwrap();
        });

        started_rx.recv_timeout(TIMEOUT).unwrap();
        assert!(
            done_rx.recv_timeout(Duration::from_millis(100)).is_err(),
            "acquire returned while no permit was available"
        );

        drop(permit);
        assert!(
            done_rx.recv_timeout(TIMEOUT).is_ok(),
            "acquire did not return after a permit was released"
        );
    }

    #[test]
    fn release_is_reusable() {
        let limiter = InflightLimiter::new(1);
        {
            let _permit = limiter.acquire();
            assert_eq!(limiter.available(), 0);
        }
        assert_eq!(limiter.available(), 1);

        let _permit = limiter.acquire();
        assert_eq!(limiter.available(), 0);
    }

    #[test]
    fn permits_are_counted() {
        let limiter = InflightLimiter::new(2);
        let first = limiter.acquire();
        let second = limiter.acquire();
        assert_eq!(limiter.available(), 0);

        let (started_tx, started_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        let waiter = limiter.clone();
        thread::spawn(move || {
            started_tx.send(()).unwrap();
            let _permit = waiter.acquire();
            done_tx.send(()).unwrap();
        });

        started_rx.recv_timeout(TIMEOUT).unwrap();
        assert!(
            done_rx.recv_timeout(Duration::from_millis(100)).is_err(),
            "acquire succeeded while all permits were held"
        );

        drop(first);
        assert!(
            done_rx.recv_timeout(TIMEOUT).is_ok(),
            "acquire did not return after one permit was released"
        );
        drop(second);
    }

    #[test]
    #[should_panic(expected = "greater than zero")]
    fn rejects_zero_permits() {
        let _ = InflightLimiter::new(0);
    }
}
