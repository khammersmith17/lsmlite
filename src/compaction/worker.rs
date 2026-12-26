use super::{cleanup::remove_stale_sstables, runner::run_compaction_job};
use crate::config::{CFG_MAX_SSTABLE_SIZE, get_config_value};
use crate::signals::CompactionSignal;
use crate::sstable::{cache::SSTableCache, iterator::compaction_iterators_from_metadata};
use tokio::sync::mpsc::Receiver;

pub(crate) async fn compaction_worker(
    mut receiver: Receiver<CompactionSignal>,
    sstable_cache: SSTableCache,
) {
    while let Some(signal) = receiver.recv().await {
        let job = match signal {
            CompactionSignal::Compaction(job) => job,
            CompactionSignal::Shutdown => return,
        };

        let target_level = job.target_level;

        let table_iters = compaction_iterators_from_metadata(&job.source_positions)
            .expect("Unable to load SSTableIterators");
        let compact_tables = run_compaction_job(
            table_iters,
            get_config_value(CFG_MAX_SSTABLE_SIZE),
            target_level,
        )
        .expect("Unable to run compaction job");

        let stale_paths = sstable_cache
            .swap_in_compact_tables(compact_tables, job)
            .await;

        remove_stale_sstables(stale_paths);

        /*
         * See if the target level has spilled to be too large.
         *
         * If so finish the compaction job all the way down.
         * */
        todo!("Determine if compaction needs to propogate further")
    }
}
