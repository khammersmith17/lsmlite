use crate::sstable::metadata::SSTableMetadata;
use std::sync::Arc;
use tokio::sync::mpsc::{Sender, error::TrySendError};

pub(crate) struct CompactionJob {
    pub(crate) target_level: usize,
    pub(crate) source_positions: Vec<SSTableMetadata>,
}

pub(crate) enum CompactionSignal {
    Compaction(CompactionJob),
    Shutdown,
}

pub enum MemtableFlushSignal {
    Flush,
    Shutdown,
}

#[derive(Clone, Debug)]
struct CompactionQueue_(Arc<Sender<CompactionSignal>>);

impl CompactionQueue_ {
    fn new(sender: Sender<CompactionSignal>) -> CompactionQueue_ {
        CompactionQueue_(Arc::new(sender))
    }
    async fn submit(&self, job: CompactionJob) {
        let _ = self.0.send(CompactionSignal::Compaction(job)).await;
    }
}

impl Drop for CompactionQueue_ {
    fn drop(&mut self) {
        self.0
            .try_send(CompactionSignal::Shutdown)
            .expect("Unable to signal to the compaction worker to shutdown")
    }
}

#[derive(Clone, Debug)]
pub(crate) struct CompactionQueue {
    queue: CompactionQueue_,
}

impl CompactionQueue {
    pub(crate) fn new(sender: Sender<CompactionSignal>) -> CompactionQueue {
        let queue = CompactionQueue_::new(sender);
        CompactionQueue { queue }
    }
    pub(crate) async fn submit_job(&self, job: CompactionJob) {
        self.queue.submit(job).await
    }
}

#[derive(Clone, Debug)]
struct FlushQueue_(Arc<Sender<MemtableFlushSignal>>);

impl FlushQueue_ {
    fn new(flush_queue: Sender<MemtableFlushSignal>) -> FlushQueue_ {
        FlushQueue_(Arc::new(flush_queue))
    }

    async fn send_flush_signal(&self) {
        let _ = self.0.send(MemtableFlushSignal::Flush).await;
    }

    fn send_flush_signal_blocking(&self) -> Result<(), TrySendError<MemtableFlushSignal>> {
        self.0.try_send(MemtableFlushSignal::Flush)
    }
}

impl Drop for FlushQueue_ {
    fn drop(&mut self) {
        // Ignore errors — the worker may have already exited.
        let _ = self.0.try_send(MemtableFlushSignal::Shutdown);
    }
}

#[derive(Clone, Debug)]
pub(crate) struct FlushQueue {
    queue: FlushQueue_,
}

impl FlushQueue {
    pub(crate) fn new(sender: Sender<MemtableFlushSignal>) -> FlushQueue {
        let queue = FlushQueue_::new(sender);

        FlushQueue { queue }
    }

    pub(crate) async fn send_flush_signal(&self) {
        self.queue.send_flush_signal().await;
    }

    pub(crate) fn send_flush_signal_blocking(
        &self,
    ) -> Result<(), TrySendError<MemtableFlushSignal>> {
        self.queue.send_flush_signal_blocking()
    }
}
