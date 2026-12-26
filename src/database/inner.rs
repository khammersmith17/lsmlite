use crate::config::{get_config_value, CFG_COMPACTION_QUEUE_SIZE, CFG_MAX_MEMTABLE_NODES, CFG_MAX_MEMTABLE_SIZE, CFG_MEMTABLE_FLUSH_QUEUE_SIZE};
use crate::error::MemtableError;
use crate::memtable::{
    Memtable,
    flush::flush_memtable,
    immutable::ImmutableMemtable,
    inner::{Blob, MemtableQuery},
};
use crate::restart::{SSTableArtifact, WalArtifact};
use crate::signals::{CompactionQueue, CompactionSignal, MemtableFlushSignal};
use crate::sstable::cache::SSTableCache;
use std::sync::{Arc, atomic::AtomicBool};
use tokio::sync::mpsc;

fn construct_memtable(live_wal: Option<WalArtifact>) -> Memtable {
    let max_size = get_config_value(CFG_MAX_MEMTABLE_SIZE) as usize;
    let max_nodes = get_config_value(CFG_MAX_MEMTABLE_NODES) as usize;
    if let Some(wal) = live_wal {
        Memtable::new_from_wal(&wal.filename, max_size, max_nodes)
            .expect("Unable to create memtable from WAL file")
    } else {
        Memtable::new(max_size, max_nodes).expect("Unable to create memtable")
    }
}

fn construct_sstable_cache(
    sstable_files: Vec<SSTableArtifact>,
    compaction_queue: CompactionQueue,
) -> SSTableCache {
    if sstable_files.is_empty() {
        SSTableCache::new(compaction_queue)
    } else {
        SSTableCache::new_from_restart(sstable_files, compaction_queue)
    }
}

/// Inner database struct that holds all implementation.
/// Type is wrapped with Arc in the publicly exposed type, `[super::LsmLite]`.
#[derive(Debug)]
pub(super) struct LsmliteInner {
    memtable: Memtable,
    sstable_cache: SSTableCache,
    poisoned: Arc<AtomicBool>,
    immutable: ImmutableMemtable,
}

impl LsmliteInner {
    pub(super) fn new(
        sstable_files: Vec<SSTableArtifact>,
        mut wal_files: Vec<WalArtifact>,
    ) -> LsmliteInner {
        let memtable = construct_memtable(wal_files.pop());
        let poisoned = Arc::new(AtomicBool::new(false));

        let compaction_queue_size = get_config_value(CFG_COMPACTION_QUEUE_SIZE) as usize;
        let (compaction_tx, compaction_rx) =
            mpsc::channel::<CompactionSignal>(compaction_queue_size);
        let compaction_queue = CompactionQueue::new(compaction_tx);

        let sstable_cache = construct_sstable_cache(sstable_files, compaction_queue);

        let flush_queue_size = get_config_value(CFG_MEMTABLE_FLUSH_QUEUE_SIZE) as usize;
        let (flush_tx, flush_rx) = mpsc::channel::<MemtableFlushSignal>(flush_queue_size);

        let immutable = ImmutableMemtable::new(wal_files, flush_tx);

        let _compaction_handle = tokio::task::spawn(crate::compaction::worker::compaction_worker(
            compaction_rx,
            sstable_cache.clone(),
        ));

        let _flush_handle = tokio::task::spawn(flush_memtable(
            immutable.clone(),
            poisoned.clone(),
            flush_rx,
            sstable_cache.clone(),
        ));

        LsmliteInner {
            memtable,
            sstable_cache,
            poisoned,
            immutable,
        }
    }

    // First check memtable.
    // Second check immutable table being flushed to disk.
    // Third check SSTables.
    pub(super) async fn get(&self, key: &[u8]) -> Option<Blob> {
        self.check_poison_flag();

        if let Some(blob) = self.read_memtable(key).await {
            return Some(blob);
        }

        if let Some(blob) = self.read_immutable_table(key).await {
            return Some(blob);
        }

        if let Ok(value) = self.sstable_cache.search(key).await {
            return Some(value);
        }

        None
    }

    async fn read_memtable(&self, key: &[u8]) -> Option<Blob> {
        match self.memtable.get(key).await {
            MemtableQuery::Data(blob) => Some(blob),
            MemtableQuery::Tombstone => None,
            _ => None,
        }
    }

    async fn read_immutable_table(&self, key: &[u8]) -> Option<Blob> {
        match self.immutable.get(key).await {
            MemtableQuery::Data(blob) => Some(blob),
            MemtableQuery::Tombstone => None,
            _ => None,
        }
    }

    pub(super) async fn delete(&self, key: Blob) {
        self.check_poison_flag();
        match self.memtable.delete(key).await {
            Ok(_) => {}
            Err(e) => {
                let MemtableError::TableFull(key, value) = e;
                self.rotate_table().await;
                // SAFETY: We now know the memtable has space.
                match value {
                    Some(_) => unreachable!(),
                    None => {
                        let _ = self.memtable.delete(key).await;
                    }
                }
            }
        }
    }

    pub(super) async fn set(&self, key: Blob, value: Blob) {
        self.check_poison_flag();
        match self.memtable.insert(key, value).await {
            Ok(_) => (),
            Err(e) => {
                let MemtableError::TableFull(key, value) = e;
                self.rotate_table().await;
                // SAFETY: We now know the memtable has space.
                match value {
                    Some(blob) => {
                        let _ = self.memtable.insert(key, blob).await;
                    }
                    None => unreachable!(),
                }
            }
        }
    }

    async fn rotate_table(&self) {
        let full_table = self
            .memtable
            .rotate()
            .await
            .expect("Unable to create fresh memtable on rotate");

        // ImmutableMemtable::insert enqueues the table and sends the flush signal.
        self.immutable.insert(full_table).await;
    }

    fn check_poison_flag(&self) {
        let flag = self.poisoned.load(std::sync::atomic::Ordering::Acquire);
        if flag {
            panic!("Database reached poisoned state")
        }
    }
}
