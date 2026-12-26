use crate::constants;
use crate::memtable::record::Record;
use crate::ssindex::trie::Trie;
use crate::sstable::{SSTable, bloom_filter::BloomFilter};
use crate::util;

pub struct CompactionWriter {
    trie: Trie,
    write_buffer: Vec<u8>,
    bloom_filter: BloomFilter,
    compact_sstables: Vec<SSTable>,
    current_table_size: u64,
    disk_offset: u64,
    max_table_size: u64,
    target_level: usize,
}

impl CompactionWriter {
    pub fn new(
        uncompact_table_count: usize,
        max_table_size: u64,
        target_level: usize,
    ) -> std::io::Result<CompactionWriter> {
        let trie = Trie::new(1024);
        let write_buffer = Vec::with_capacity(4096);
        let compact_sstables = Vec::with_capacity(uncompact_table_count);

        let bloom_filter = BloomFilter::new(1024);
        Ok(CompactionWriter {
            trie,
            write_buffer,
            bloom_filter,
            compact_sstables,
            current_table_size: 0_u64,
            disk_offset: constants::HEADER_SIZE,
            max_table_size,
            target_level,
        })
    }

    fn flush_to_sstable(&mut self) -> std::io::Result<()> {
        let bm = std::mem::replace(&mut self.bloom_filter, BloomFilter::new(1024_usize));
        let trie = std::mem::replace(&mut self.trie, Trie::new(1024_usize));
        let buffer = std::mem::replace(&mut self.write_buffer, Vec::with_capacity(4096));
        let path = util::generate_sstable_file_name(self.target_level);
        let sstable = SSTable::from_buffer(trie, bm, buffer, path)?;
        self.compact_sstables.push(sstable);
        self.disk_offset = constants::HEADER_SIZE;
        Ok(())
    }

    /// Push a data record into the SSTable file.
    /// Expects a data record, not a tombstone record.
    pub fn push(&mut self, record: Record) -> std::io::Result<()> {
        if (self.write_buffer.len() + record.size()) as u64 >= self.max_table_size {
            self.flush_to_sstable();
        }

        self.bloom_filter.insert(record.key());
        let record_size = record.size();
        self.trie.insert(record.key(), self.disk_offset);

        self.write_buffer.extend(record.take_blob());
        self.disk_offset += record_size as u64;

        Ok(())
    }

    /// Flush buffer, then write index block, and bloom filter.
    pub fn finish(mut self) -> std::io::Result<Vec<SSTable>> {
        // Flush the remaining records buffer.
        self.flush_to_sstable()?;
        let Self {
            compact_sstables, ..
        } = self;
        Ok(compact_sstables)
    }
}
