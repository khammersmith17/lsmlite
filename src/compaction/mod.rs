mod cleanup;
mod runner;
pub(crate) mod worker;
mod writer;

#[cfg(test)]
mod tests {
    use super::runner::run_compaction_job;
    use crate::constants;
    use crate::memtable::inner::MemtableInner;
    use crate::sstable::SSTable;
    use crate::sstable::encode::write_memtable_to_sstable;
    use crate::sstable::iterator::SSTableIterator;
    use std::path::PathBuf;
    use std::sync::Arc;

    struct TempFile(PathBuf);
    impl Drop for TempFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    fn unique_test_path() -> PathBuf {
        use std::sync::atomic::{AtomicU64, Ordering};
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        format!("test_compaction_{id}.sstable").into()
    }

    // None = tombstone, Some(v) = data record
    fn make_sstable(entries: &[(&[u8], Option<&[u8]>)]) -> (SSTable, TempFile) {
        let (mut inner, wal_path) = MemtableInner::new_for_test();
        for (key, data) in entries {
            match data {
                Some(v) => inner.insert_data_record(key.to_vec(), v.to_vec()).unwrap(),
                None => inner.insert_tombstone_record(key.to_vec()).unwrap(),
            }
        }
        let path = unique_test_path();
        let sstable = write_memtable_to_sstable(Arc::new(inner), path.clone()).unwrap();
        let _ = std::fs::remove_file(&wal_path);
        (sstable, TempFile(path))
    }

    fn to_iter(table: &SSTable) -> SSTableIterator {
        let meta = table.get_metadata().unwrap();
        SSTableIterator::new_from_sstable_metadata(meta).unwrap()
    }

    fn run_compaction(iters: Vec<SSTableIterator>) -> Vec<SSTable> {
        run_compaction_job(iters, constants::DEFAULT_MAX_SSTABLE_SIZE, 1)
    }

    #[tokio::test]
    async fn test_disjoint_keys_all_present() {
        let (t0, _g0) = make_sstable(&[(b"a", Some(b"va")), (b"c", Some(b"vc"))]);
        let (t1, _g1) = make_sstable(&[(b"b", Some(b"vb")), (b"d", Some(b"vd"))]);

        let iters = vec![to_iter(&t0), to_iter(&t1)];
        let compact = run_compaction(iters);
        let _guards: Vec<TempFile> = compact
            .iter()
            .map(|t| TempFile(t.disk_path.clone()))
            .collect();
        let t = &compact[0];

        assert!(t.search(b"a").await.is_ok());
        assert!(t.search(b"b").await.is_ok());
        assert!(t.search(b"c").await.is_ok());
        assert!(t.search(b"d").await.is_ok());
    }

    #[tokio::test]
    async fn test_newer_table_wins_on_duplicate_key() {
        // index 0 = newer (lower table_idx = higher priority in heap)
        let (newer, _g0) = make_sstable(&[(b"k", Some(b"new_val"))]);
        let (older, _g1) = make_sstable(&[(b"k", Some(b"old_val"))]);

        let iters = vec![to_iter(&newer), to_iter(&older)];
        let compact = run_compaction(iters);
        let _guards: Vec<TempFile> = compact
            .iter()
            .map(|t| TempFile(t.disk_path.clone()))
            .collect();

        assert_eq!(compact[0].search(b"k").await.unwrap(), b"new_val".to_vec());
    }

    #[tokio::test]
    async fn test_tombstone_dropped_from_output() {
        let (t0, _g0) = make_sstable(&[(b"k", None)]);

        let iters = vec![to_iter(&t0)];
        let compact = run_compaction(iters);
        let _guards: Vec<TempFile> = compact
            .iter()
            .map(|t| TempFile(t.disk_path.clone()))
            .collect();

        assert!(compact[0].search(b"k").await.is_err());
    }

    #[tokio::test]
    async fn test_tombstone_hides_older_data() {
        let (newer, _g0) = make_sstable(&[(b"k", None)]);
        let (older, _g1) = make_sstable(&[(b"k", Some(b"stale"))]);

        let iters = vec![to_iter(&newer), to_iter(&older)];
        let compact = run_compaction(iters);
        let _guards: Vec<TempFile> = compact
            .iter()
            .map(|t| TempFile(t.disk_path.clone()))
            .collect();

        assert!(compact[0].search(b"k").await.is_err());
    }

    #[tokio::test]
    async fn test_output_keys_are_sorted() {
        let (t0, _g0) = make_sstable(&[(b"z", Some(b"vz")), (b"a", Some(b"va"))]);

        let iters = vec![to_iter(&t0)];
        let compact = run_compaction(iters);
        let _guards: Vec<TempFile> = compact
            .iter()
            .map(|t| TempFile(t.disk_path.clone()))
            .collect();

        assert_eq!(compact[0].search(b"a").await.unwrap(), b"va".to_vec());
        assert_eq!(compact[0].search(b"z").await.unwrap(), b"vz".to_vec());
    }
}
