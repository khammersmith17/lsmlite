use super::SSTable;
use super::metadata::SSTableMetadata;
use crate::config::{CFG_BASE_LEVEL_MAX_MB, CFG_LEVEL_ZERO_SIZE, get_config_value};
use crate::constants;
use crate::error::SSTableError;
use crate::memtable::inner::Blob;
use crate::restart::{SSTableArtifact, reconcile::reconcile_level_map};
use crate::signals::CompactionJob;
use crate::unpack_table_search;
use std::cmp::Ordering;
use std::collections::{BTreeMap, HashSet};
use std::num::NonZeroUsize;
use std::ops::Range;
use std::path::{Path, PathBuf};

fn disk_artifact_to_table(
    disk_artifacts: Vec<SSTableArtifact>,
    capacity: usize,
) -> Result<Vec<SSTable>, SSTableError> {
    let mut level = Vec::with_capacity(capacity);
    for t in disk_artifacts.into_iter() {
        let SSTableArtifact { filename, .. } = t;
        level.push(SSTable::from_path(filename)?);
    }

    Ok(level)
}

fn get_range_to_splice(tables: &[SSTable], to_remove: &[SSTableMetadata]) -> Range<usize> {
    let paths_to_remove: HashSet<&Path> = to_remove.iter().map(|m| m.path.as_path()).collect();

    let mut i = 0_usize;
    while !paths_to_remove.contains(tables[i].disk_path.as_path()) {
        i += 1;
    }

    let start = i;

    while paths_to_remove.contains(tables[i].disk_path.as_path()) {
        i += 1;
    }

    let end = i;
    start..end
}

// Level 0 cache, this level implements different caching logic in order to be cheap to insert.
#[derive(Debug)]
pub struct LevelZero {
    // Never resize
    level: Vec<SSTable>,
    capacity: usize,
}

impl LevelZero {
    fn new_empty(capacity: usize) -> LevelZero {
        let level: Vec<SSTable> = Vec::with_capacity(capacity);
        LevelZero { capacity, level }
    }

    fn new(tables: Vec<SSTableArtifact>, capacity: usize) -> Result<LevelZero, SSTableError> {
        if tables.is_empty() {
            return Ok(LevelZero::new_empty(capacity));
        }

        let level = disk_artifact_to_table(tables, capacity)?;
        Ok(LevelZero { level, capacity })
    }

    fn clear(&mut self) {
        self.level.clear()
    }

    async fn get(&self, key: &[u8]) -> Result<Blob, SSTableError> {
        for sst in &self.level {
            unpack_table_search!(sst.search(key).await);
        }
        Err(SSTableError::DiskRecordNotFound)
    }

    // Insert a newly flushed SSTable into level 0. Returns whether the level has become full.
    async fn write(&mut self, table: SSTable) -> bool {
        self.level.push(table);
        self.level.len() >= self.capacity
    }

    fn query_metadata(&self, level_position: usize) -> std::io::Result<SSTableMetadata> {
        debug_assert!(level_position < self.capacity);
        self.level[level_position].get_metadata()
    }

    fn pop_tables(&mut self, meta: &[SSTableMetadata]) {
        let splice_range = get_range_to_splice(&self.level, meta);
        let _ = self.level.splice(splice_range, vec![]);
    }
}

/*
* Consider:
* should the level table be a VecDeque?
* When a new SSTable comes down from being compacted above, it likely will merge with some tables
* in the middle. Though the vec will be ~small, the entries will be expensive to copy and move
* over, since they store both the trie and the bloom filter.
*
* */

// Capture the key and return an Fn to perform binary search using the key.
fn candidate_table_search_fn<'a>(key: &'a [u8]) -> Box<dyn Fn(&SSTable) -> Ordering + 'a> {
    Box::new(|table: &SSTable| {
        // Order of key relative to min/max key.
        let cmp_min = table.min_key().cmp(key);
        let cmp_max = table.max_key().cmp(key);

        match (cmp_min, cmp_max) {
            // If min_key is <= key and max_key is >= key.
            (Ordering::Less | Ordering::Equal, Ordering::Greater | Ordering::Equal) => {
                Ordering::Equal
            }
            (_, Ordering::Less) => Ordering::Greater,
            _ => Ordering::Less,
        }
    })
}

fn binary_search_for_candidate_sstable(key: &[u8], level: &[SSTable]) -> Option<usize> {
    let Ok(c) = level.binary_search_by(candidate_table_search_fn(key)) else {
        return None;
    };
    Some(c)
}

// Holds levels 1..n.
#[derive(Debug)]
struct CacheLevel {
    table: Vec<SSTable>,
    // What level in the SSTableCache this is.
    level: u8,
    // stores the min key compacted to perform round robin SSTable eviction at this level.
    compaction_key: Blob,
    // Max cumulative size for the current level.
    max_size: u64,
    // Current level size, summed across all SSTables.
    current_size: u64,
}

impl CacheLevel {
    // Build a new Cache Level from disk artifacts.
    //
    // Expects a non empty set of disk artifacts to build from.
    fn new_from_disk(
        disk_artifacts: Vec<SSTableArtifact>,
        level: u8,
        max_size: u64,
    ) -> Result<CacheLevel, SSTableError> {
        debug_assert!(!disk_artifacts.is_empty());
        let capacity = disk_artifacts.len();
        let mut table = disk_artifact_to_table(disk_artifacts, capacity)?;
        table.sort();
        let compaction_key = table.first().unwrap().min_key().to_vec();
        let current_size: u64 = table.iter().map(|t| t.size).sum();

        Ok(CacheLevel {
            table,
            level,
            compaction_key,
            max_size,
            current_size,
        })
    }

    fn new(mut table: Vec<SSTable>, level: u8, max_size: u64) -> CacheLevel {
        table.sort();
        let compaction_key = table.first().unwrap().min_key().to_vec();
        let current_size: u64 = table.iter().map(|t| t.size).sum();

        CacheLevel {
            table,
            level,
            compaction_key,
            max_size,
            current_size,
        }
    }

    fn get_next_compaction_key(&self) -> &[u8] {
        &self.compaction_key
    }

    fn needs_compaction(&self) -> bool {
        self.current_size >= self.max_size
    }

    fn query_metadata(&self, level_position: usize) -> std::io::Result<SSTableMetadata> {
        debug_assert!(level_position < self.table.len());
        self.table[level_position].get_metadata()
    }

    fn pop_tables(&mut self, meta: &[SSTableMetadata]) {
        let splice_range = get_range_to_splice(&self.table, meta);
        let popped = self.table.splice(splice_range, vec![]);
        let popped_size: u64 = popped.into_iter().map(|t| t.size).sum();
        self.current_size = self.current_size.saturating_sub(popped_size);
    }

    // Binary search the (start, end) ranges to determine the SSTable file where the key could be.
    // Then search that file.
    pub(crate) async fn get(&self, key: &[u8]) -> Result<Blob, SSTableError> {
        let Some(candidate_table) = binary_search_for_candidate_sstable(key, &self.table) else {
            return Err(SSTableError::DiskRecordNotFound);
        };
        self.table[candidate_table].search(key).await
    }

    // Inserts the new compact tables into the level.
    // Assumes that the stale tables have alreay been evicted.
    fn insert(&mut self, tables: Vec<SSTable>) {
        if tables.is_empty() {
            return;
        }
        let added_size: u64 = tables.iter().map(|t| t.size).sum();
        // Assumes tables to overwrise is non empty.
        let range_min_key = tables.first().unwrap().min_key();

        // Find insertion point based on the min key in the new compact table range.
        let insertion_point = self.table.partition_point(|t| t.max_key() < range_min_key);

        // Overwrite old with new.
        let _ = self.table.splice(insertion_point..insertion_point, tables);
        self.current_size += added_size;
    }
}

// Group artifacts by level for insertion into the level cache. Returns the level map after being
// transformed for a compact level cache and consistent on disk state.
fn group_table_artifacts_by_level(
    sstable_artifacts: Vec<SSTableArtifact>,
) -> BTreeMap<usize, Vec<SSTableArtifact>> {
    let mut level_map: BTreeMap<usize, Vec<SSTableArtifact>> = BTreeMap::new();
    for artifact in sstable_artifacts.into_iter() {
        let level = artifact.level;

        if let Some(level_vec) = level_map.get_mut(&level) {
            level_vec.push(artifact);
        } else {
            level_map.insert(level, vec![artifact]);
        }
    }

    reconcile_level_map(&mut level_map);
    level_map
}

#[derive(Debug)]
pub(super) struct SSTableLevelCache {
    zero: LevelZero,
    tables: Vec<CacheLevel>,
}

impl SSTableLevelCache {
    pub(crate) fn new(
        sstable_artifacts: Vec<SSTableArtifact>,
    ) -> Result<SSTableLevelCache, SSTableError> {
        if sstable_artifacts.is_empty() {
            return Ok(SSTableLevelCache::new_empty());
        }

        let level_zero_size = get_config_value(CFG_LEVEL_ZERO_SIZE) as usize;
        let base_level_max_mb = get_config_value(CFG_BASE_LEVEL_MAX_MB);

        let mut level_map = group_table_artifacts_by_level(sstable_artifacts);

        let zero = if let Some(level_zero) = level_map.remove(&constants::DEFAULT_CACHE_LEVEL) {
            LevelZero::new(level_zero, level_zero_size)?
        } else {
            LevelZero::new_empty(level_zero_size)
        };

        let mut tables: Vec<CacheLevel> = Vec::with_capacity(level_map.len());
        for (level, disk_artifacts) in level_map.into_iter() {
            tables.push(CacheLevel::new_from_disk(
                disk_artifacts,
                level as u8,
                base_level_max_mb * (level as u64 * 10_u64),
            )?);
        }

        Ok(SSTableLevelCache { zero, tables })
    }

    pub(crate) fn new_empty() -> SSTableLevelCache {
        let zero = LevelZero::new_empty(get_config_value(CFG_LEVEL_ZERO_SIZE) as usize);
        let tables: Vec<CacheLevel> = vec![];
        SSTableLevelCache { zero, tables }
    }

    // Query the level to see if compaction is needed. Pass the max size for the given level.
    // Level query must be non zero, given compaction is always triggered when level 0 is marked
    // full on insert.
    pub(crate) async fn level_needs_compaction(&self, level: NonZeroUsize) -> bool {
        let level = level.get() - 1;
        if level >= self.tables.len() {
            return false;
        }
        self.tables[level].needs_compaction()
    }

    // For a get, first check level 0, then search down the level tree.
    pub(crate) async fn read(&self, key: &[u8]) -> Result<Blob, SSTableError> {
        // Check level 0 first
        unpack_table_search!(self.zero.get(key).await);

        for level in &self.tables {
            unpack_table_search!(level.get(key).await);
        }

        Err(SSTableError::DiskRecordNotFound)
    }

    pub(crate) async fn write_to_root(&mut self, table: SSTable) -> bool {
        self.zero.write(table).await
    }

    pub(crate) fn write_at_level(&mut self, tables: Vec<SSTable>, level: NonZeroUsize) {
        self.tables[level.get() - 1].insert(tables)
    }

    // Insert new level if the level cache has spilled to a new level.
    pub(crate) fn query_metadata(
        &self,
        level: usize,
        level_offset: usize,
    ) -> std::io::Result<SSTableMetadata> {
        debug_assert!(level <= self.tables.len());

        if level == 0 {
            self.zero.query_metadata(level_offset)
        } else {
            self.tables[level - 1].query_metadata(level_offset)
        }
    }

    pub(super) fn swap_in_compact_tables(
        &mut self,
        compact_tables: Vec<SSTable>,
        job: CompactionJob,
    ) -> Vec<PathBuf> {
        let CompactionJob {
            target_level,
            source_positions,
        } = job;

        let stale_paths = self.remove_compact_source_tables(source_positions);

        // Insert new level if the level cache has spilled to a new level.
        if target_level > self.tables.len() {
            self.tables.push(CacheLevel::new(
                compact_tables,
                target_level as u8,
                get_config_value(CFG_BASE_LEVEL_MAX_MB) * (10_u64.pow(target_level as u32 - 1)),
            ));
            return stale_paths;
        }
        self.tables[target_level - 1].insert(compact_tables);
        stale_paths
    }

    fn remove_compact_source_tables(
        &mut self,
        mut positions: Vec<SSTableMetadata>,
    ) -> Vec<PathBuf> {
        if positions.is_empty() {
            return vec![];
        }
        positions.sort_by_key(|p| p.level);

        let mut curr_level = 0_usize;
        let mut curr_start = 0_usize;

        for (i, pos) in positions.iter().enumerate() {
            if pos.level != curr_level {
                self.remove_tables_from_level(curr_level, &positions[curr_start..i]);
                curr_level = pos.level;
                curr_start = i;
            }
        }
        self.remove_tables_from_level(curr_level, &positions[curr_start..]);

        positions.into_iter().map(|t| t.path).collect()
    }

    fn remove_tables_from_level(&mut self, level: usize, tables: &[SSTableMetadata]) {
        if tables.is_empty() {
            return;
        }
        if level == 0 {
            self.zero.pop_tables(tables);
        } else {
            self.tables[level - 1].pop_tables(tables);
        }
    }

    pub(crate) fn start_compaction(&self, base_level: NonZeroUsize) -> Vec<usize> {
        let start_level = base_level.get() - 1;
        todo!()
    }
}
