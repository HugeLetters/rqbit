use std::{collections::HashMap, sync::Arc};

use parking_lot::Mutex;
use tokio::sync::Semaphore;

/// A tool to limit the number of blocking threads used concurrently to prevent
/// runtime starvation.
///
/// Also shortcuts for single-threaded tokio runtime to simply call the function, unlike
/// "tokio::task::block_in_place" which would panic.
#[derive(Clone, Debug)]
pub struct BlockingSpawner {
    allow_block_in_place: bool,
    concurrent_block_in_place_semaphore: Arc<Semaphore>,
}

impl BlockingSpawner {
    pub fn new(max_blocking_threads: usize) -> Self {
        let handle = tokio::runtime::Handle::current();
        let allow_block_in_place = match handle.runtime_flavor() {
            tokio::runtime::RuntimeFlavor::CurrentThread => false,
            tokio::runtime::RuntimeFlavor::MultiThread => true,
            _ => true,
        };
        Self {
            allow_block_in_place,
            concurrent_block_in_place_semaphore: Arc::new(Semaphore::new(
                max_blocking_threads.max(1),
            )),
        }
    }

    /// Only call this if you can't call the async function block_in_place_with_semaphore
    /// E.g. if you you have non-send objects on the stack.
    pub fn block_in_place<F: FnOnce() -> R, R>(&self, f: F) -> R {
        if self.allow_block_in_place {
            return tokio::task::block_in_place(f);
        }

        f()
    }

    /// like "block_in_place" but limit concurrency.
    pub async fn block_in_place_with_semaphore<F: FnOnce() -> R, R>(&self, f: F) -> R {
        if self.allow_block_in_place {
            let _permit = self
                .concurrent_block_in_place_semaphore
                .acquire()
                .await
                .unwrap();
            return tokio::task::block_in_place(f);
        }

        f()
    }

    pub fn semaphore(&self) -> Arc<Semaphore> {
        self.concurrent_block_in_place_semaphore.clone()
    }
}

/// How much goes on at once on one drive. A drive that answers no more keeps what waits for it, so
/// it can use up its own only.
#[derive(Clone)]
pub(crate) struct DriveLimits {
    /// Its reads and writes.
    pub spawner: BlockingSpawner,
    /// The torrents being checked.
    pub checks: Arc<Semaphore>,
}

/// Each drive's limits (`AddTorrentOptions::drive`), all of the same size.
pub(crate) struct Drives {
    threads: usize,
    checks: usize,
    /// Those of the torrents that name no drive.
    unnamed: DriveLimits,
    named: Mutex<HashMap<String, DriveLimits>>,
}

/// How many drives have limits of their own, so there's a bound on the threads: any more share the
/// unnamed one's.
const MAX_DRIVES: usize = 8;

impl Drives {
    pub fn new(threads: usize, checks: usize) -> Self {
        Self {
            threads,
            checks,
            unnamed: Self::limits(threads, checks),
            named: Default::default(),
        }
    }

    fn limits(threads: usize, checks: usize) -> DriveLimits {
        DriveLimits {
            spawner: BlockingSpawner::new(threads),
            checks: Arc::new(Semaphore::new(checks)),
        }
    }

    pub fn of(&self, drive: Option<&str>) -> DriveLimits {
        let Some(drive) = drive else {
            return self.unnamed.clone();
        };
        let mut named = self.named.lock();
        // Those no torrent has any more.
        named.retain(|_, limits| Arc::strong_count(&limits.checks) > 1);
        if !named.contains_key(drive) && named.len() >= MAX_DRIVES {
            return self.unnamed.clone();
        }
        named
            .entry(drive.to_owned())
            .or_insert_with(|| Self::limits(self.threads, self.checks))
            .clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_drives_limits_are_bounded_and_a_drive_no_longer_used_makes_room() {
        let drives = Drives::new(1, 1);
        let same = |a: &DriveLimits, b: &DriveLimits| Arc::ptr_eq(&a.checks, &b.checks);
        let mut used: Vec<_> = (0..MAX_DRIVES)
            .map(|n| drives.of(Some(&n.to_string())))
            .collect();
        let unnamed = drives.of(None);
        assert!(used.iter().all(|limits| !same(limits, &unnamed)));
        assert!(same(&drives.of(Some("0")), &used[0]));
        assert!(same(&drives.of(Some("one more")), &unnamed));
        used.pop();
        assert!(!same(&drives.of(Some("one more")), &unnamed));
    }
}
