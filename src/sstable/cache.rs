use super::SSTable;
use super::level_cache::SSTableLevelCache;
use crate::error::SSTableError;
use crate::memtable::inner::Blob;
use crate::restart::SSTableArtifact;
use crate::signals::CompactionJob;
use crate::signals::CompactionQueue;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::RwLock;

#[derive(Clone, Debug)]
pub struct SSTableCache {
    cache: Arc<RwLock<SSTableLevelCache>>,
    compaction_queue: CompactionQueue,
}

impl SSTableCache {
    pub fn new(compaction_queue: CompactionQueue) -> SSTableCache {
        let cache = Arc::new(RwLock::new(SSTableLevelCache::new_empty()));
        SSTableCache {
            cache,
            compaction_queue,
        }
    }

    /// Read in SSTables from disk on restart. Tables are sorted from newest to oldest by `[crate::restart]` module.
    pub fn new_from_restart(
        disk_tables: Vec<SSTableArtifact>,
        compaction_queue: CompactionQueue,
    ) -> SSTableCache {
        if disk_tables.is_empty() {
            return SSTableCache::new(compaction_queue);
        }
        let level_cache = SSTableLevelCache::new(disk_tables)
            .expect("Unable to load SSTable level cache from disk on restart");
        let cache = Arc::new(RwLock::new(level_cache));
        SSTableCache {
            cache,
            compaction_queue,
        }
    }

    pub async fn search(&self, key: &[u8]) -> Result<Blob, SSTableError> {
        let handle = self.cache.read().await;
        handle.read(key).await
    }

    pub async fn push(&self, table: SSTable) {
        let level_zero_full = {
            let mut handle = self.cache.write().await;
            handle.write_to_root(table).await
        };
        if level_zero_full {
            self.sumbit_level_zero_compaction();
        }
    }

    fn sumbit_level_zero_compaction(&self) {
        todo!()
    }

    /// Take the compacted tables and swap them into the cache.
    /// Returns the stale paths to clean up.
    pub(crate) async fn swap_in_compact_tables(
        &self,
        compact_tables: Vec<SSTable>,
        job: CompactionJob,
    ) -> Vec<PathBuf> {
        let mut handle = self.cache.write().await;
        handle.swap_in_compact_tables(compact_tables, job)
    }
}
