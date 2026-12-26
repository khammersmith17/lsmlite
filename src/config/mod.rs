use crate::constants;
use serde::Deserialize;
pub(crate) mod access;
use access::GLOBAL_CONFIG;

pub(crate) const CFG_MAX_MEMTABLE_NODES: &str = "max_memtable_nodes";
pub(crate) const CFG_MAX_MEMTABLE_SIZE: &str = "max_memtable_size";
pub(crate) const CFG_COMPACTION_QUEUE_SIZE: &str = "compaction_queue_size";
pub(crate) const CFG_MEMTABLE_FLUSH_QUEUE_SIZE: &str = "memtable_flush_queue_size";
pub(crate) const CFG_MAX_SSTABLE_SIZE: &str = "max_sstable_size";
pub(crate) const CFG_LEVEL_ZERO_SIZE: &str = "level_zero_size";
pub(crate) const CFG_BASE_LEVEL_MAX_MB: &str = "base_level_max_mb";
pub(crate) const CFG_SSTABLE_SIZE: &str = "sstable_size";

pub(crate) fn set_config(config: LsmliteConfig) {
    GLOBAL_CONFIG
        .set(config)
        .expect("Config set multiple times")
}

pub(crate) fn get_config_value(key: &str) -> u64 {
    GLOBAL_CONFIG
        .get()
        .expect("Config has not been yet")
        .query(key)
}

#[derive(Deserialize, Debug)]
pub struct LsmliteConfig {
    pub max_memtable_nodes: u64,
    pub max_memtable_size: u64,
    pub compaction_rate: u64,
    pub compaction_queue_size: u64,
    pub memtable_flush_queue_size: u64,
    pub(crate) max_sstable_size: u64,
    pub(crate) level_zero_size: u64,
    pub(crate) base_level_max_mb: u64,
    pub(crate) sstable_size: u64,
}

impl Default for LsmliteConfig {
    fn default() -> LsmliteConfig {
        LsmliteConfig {
            max_memtable_nodes: constants::DEFAULT_MAX_MEMTABLE_NODES,
            max_memtable_size: constants::DEFAULT_MAX_MEMTABLE_SIZE,
            compaction_rate: constants::DEFAULT_COMPACTION_RATE,
            compaction_queue_size: constants::DEFAULT_COMPACTION_QUEUE_SIZE,
            memtable_flush_queue_size: constants::DEFAULT_MEMTABLE_FLUSH_QUEUE,
            max_sstable_size: constants::DEFAULT_MAX_SSTABLE_SIZE,
            level_zero_size: constants::DEFAULT_LEVEL_ZERO_SIZE,
            base_level_max_mb: constants::DEFAULT_BASE_LEVEL_MAX_MB,
            sstable_size: constants::DEFAULT_SSTABLE_SIZE,
        }
    }
}

impl LsmliteConfig {
    fn query(&self, key: &str) -> u64 {
        match key {
            "max_memtable_nodes" => self.max_memtable_nodes,
            "max_memtable_size" => self.max_memtable_size,
            "compaction_rate" => self.compaction_rate,
            "compaction_queue_size" => self.compaction_queue_size,
            "memtable_flush_queue_size" => self.memtable_flush_queue_size,
            "max_sstable_size" => self.max_sstable_size,
            "level_zero_size" => self.level_zero_size,
            "base_level_max_mb" => self.base_level_max_mb,
            "sstable_size" => self.sstable_size,
            _ => unreachable!("Invalid config key"),
        }
    }
}
