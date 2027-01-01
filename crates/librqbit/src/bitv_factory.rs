use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::bail;

use crate::{api::TorrentIdOrHash, bitv::BitV, type_aliases::BF};

/// Whether a check was asked to stop. Once it was, and [`Self::saved`] returned, the check changes
/// nothing saved: what's saved may be the same torrent's, added again.
#[derive(Default)]
pub struct CheckStop {
    asked: AtomicBool,
    // Held from the question whether it was asked until the change is made.
    saving: tokio::sync::Mutex<()>,
    // A change was let begin.
    #[cfg(test)]
    begun: AtomicBool,
}

impl CheckStop {
    /// Doesn't wait for a change under way, which may take as long as its disk does.
    pub fn ask(&self) {
        self.asked.store(true, Ordering::Relaxed);
    }

    pub fn withdraw(&self) {
        self.asked.store(false, Ordering::Relaxed);
    }

    pub fn asked(&self) -> &AtomicBool {
        &self.asked
    }

    pub fn is_asked(&self) -> bool {
        self.asked.load(Ordering::Relaxed)
    }

    /// Waits for a change under way ([`Self::unless_asked`]).
    pub async fn saved(&self) {
        drop(self.saving.lock().await);
    }

    /// Changes what's saved, or fails if the check was asked to stop. `change` has no await, so
    /// nothing of it goes on once this future is dropped.
    pub async fn unless_asked<R>(
        &self,
        change: impl FnOnce() -> anyhow::Result<R>,
    ) -> anyhow::Result<R> {
        let _saving = self.saving.lock().await;
        if self.is_asked() {
            bail!("initial check paused");
        }
        #[cfg(test)]
        self.begun.store(true, Ordering::Relaxed);
        change()
    }

    #[cfg(test)]
    pub(crate) fn has_begun(&self) -> bool {
        self.begun.load(Ordering::Relaxed)
    }
}

/// `clear` and `store_initial_check` change nothing for a check that was asked to stop, in the JSON
/// store; the Postgres one doesn't look.
#[async_trait::async_trait]
pub trait BitVFactory: Send + Sync {
    async fn load(&self, id: TorrentIdOrHash) -> anyhow::Result<Option<Box<dyn BitV>>>;
    async fn clear(&self, id: TorrentIdOrHash, stop: &CheckStop) -> anyhow::Result<()>;
    async fn store_initial_check(
        &self,
        id: TorrentIdOrHash,
        b: BF,
        stop: &CheckStop,
    ) -> anyhow::Result<Box<dyn BitV>>;
}

pub struct NonPersistentBitVFactory {}

#[async_trait::async_trait]
impl BitVFactory for NonPersistentBitVFactory {
    async fn load(&self, _: TorrentIdOrHash) -> anyhow::Result<Option<Box<dyn BitV>>> {
        Ok(None)
    }

    async fn clear(&self, _id: TorrentIdOrHash, _stop: &CheckStop) -> anyhow::Result<()> {
        Ok(())
    }

    async fn store_initial_check(
        &self,
        _id: TorrentIdOrHash,
        b: BF,
        _stop: &CheckStop,
    ) -> anyhow::Result<Box<dyn BitV>> {
        Ok(Box::new(b))
    }
}
