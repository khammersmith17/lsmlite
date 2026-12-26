use crate::constants;
use crate::memtable::{immutable::ImmutableMemtable, inner::MemtableInner};
use crate::signals::MemtableFlushSignal;
use crate::sstable::encode::write_memtable_to_sstable;
use crate::sstable::{SSTable, cache::SSTableCache};
use crate::util;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::mpsc::Receiver;

// Flush a full memtable and send signal to background compaction thread to read in the new SSTable
// file and push it onto the SSTable cache.
pub async fn flush_memtable(
    immutable: ImmutableMemtable,
    poisoned_flag: Arc<AtomicBool>,
    mut flush_recv: Receiver<MemtableFlushSignal>,
    cache: SSTableCache,
) {
    while let Some(memtable_signal) = flush_recv.recv().await {
        if matches!(memtable_signal, MemtableFlushSignal::Shutdown) {
            return;
        }

        /*
         * Get a pointer to the head of the immutable table queue.
         * Flush the memtable, and get back the in memory metadata from the flusher.
         * Push the memtable to the root of the cache.
         * Pop the table from the immutable table queue.
         *
         * This ensures the immutable memtable is queryable from the immutable queue until it is
         * stored in the cache. This will be the only runner that will remove tables from this
         * state.
         *
         * Data in the table queued to be flushed is available in the immutable table until it is
         * queryable from the sstable cache. There is a short period of time where the data is
         * queryable in both. The redudancy here is ok.
         * */
        let memtable = immutable.get_head_pointer().await;
        let Ok(table) = flush_memtable_ref(memtable) else {
            poisoned_flag.store(true, Ordering::Release);
            return;
        };
        cache.push(table).await;
        immutable.pop_flushed_table().await;
    }
}

fn flush_memtable_ref(table: Arc<MemtableInner>) -> std::io::Result<SSTable> {
    let path = util::generate_sstable_file_name(constants::DEFAULT_CACHE_LEVEL);
    write_memtable_to_sstable(table, path)
}
