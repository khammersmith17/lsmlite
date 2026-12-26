// SSTABLE HEADER
pub const LSMLITE_SSTABLE_HEADER: [u8; 7] = *b"lsmlite";
pub const V0_HEADER: u16 = 0_u16;
// size of magic header + version.
pub const HEADER_SIZE: u64 = 9_u64;

// DISK RECORD HEADERS
pub const DATA_LOG_HEADER: u8 = 0_u8;
pub const TOMBSTONE_LOG_HEADER: u8 = 1_u8;

// DEFAULT SSTABLE CONFIGS
pub const DISK_BLOCK_SIZE: u64 = 4_000_u64; // 4 KB
pub const FOOTER_SIZE: u64 = 24_u64;
pub const DEFAULT_COMPACTION_RATE: u64 = 10_u64;
pub const DEFAULT_COMPACTION_QUEUE_SIZE: u64 = 100_u64;

// DEFAULT WAL CONFIGS
pub const DEFAULT_WAL_BUFFER_SIZE: usize = 64_000_usize; // 64 KB
pub const DEFAULT_WAL_BUFFER_CAPACITY: usize = 100_000_usize; // 100 KB
pub const DEFAULT_WAL_BUFFER_FLUSH_TIME: u128 = 400_u128; // 400 ms

// DEFAULT MEMTABLE CONFIGS
pub const DEFAULT_MAX_MEMTABLE_NODES: u64 = 4096_u64; // 4k
pub const DEFAULT_MAX_MEMTABLE_SIZE: u64 = 4_000_000_u64; // 4 MB
pub const DEFAULT_MEMTABLE_FLUSH_QUEUE: u64 = 100_u64;

// CONFIG FILE PATH
pub const LSMLITE_CONFIG_FILE_PATH: &str = "lsmlite_conf.yaml";

// DATA CONSTRAINTS
pub const MAX_MESSAGE_SIZE: usize = (2 << 19) * 10;
pub const MAX_KEY_SIZE: usize = 1024; // 1 KB

// 4KB buffer size for initial read when seeking directly to offset of a record.
pub const RECORD_READ_BUFFER_SIZE: u64 = 4096;

// SSTABLE CACHE
pub(crate) const DEFAULT_CACHE_LEVEL: usize = 0_usize;

// DEFAULT COMPACTION CONFIG
pub(crate) const DEFAULT_MAX_SSTABLE_SIZE: u64 = 64_000_000_u64; // 64 MB
pub(crate) const DEFAULT_LEVEL_ZERO_SIZE: u64 = 4_u64;
pub(crate) const DEFAULT_BASE_LEVEL_MAX_MB: u64 = 256_u64; // 256 MB
pub(crate) const DEFAULT_SSTABLE_SIZE: u64 = 4_000_000_u64; // 4 MB
