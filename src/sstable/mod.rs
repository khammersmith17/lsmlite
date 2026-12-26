use crate::constants;
use crate::disk;
use crate::error::SSTableError;
use crate::memtable::inner::Blob;
use crate::ssindex::SstIndex;
use crate::ssindex::trie::Trie;
use crate::sstable::bloom_filter::BloomFilter;
use crate::util;
use std::cmp::Ordering;
use std::fs::File;
use std::io::Read;
use std::path::PathBuf;
pub(crate) mod bloom_filter;
pub(crate) mod cache;
pub(crate) mod encode;
pub(crate) mod footer;
pub(crate) mod iterator;
pub(crate) mod level_cache;
pub(crate) mod metadata;
pub(crate) mod position;

fn validate_buffer_and_get_version(fd: &mut File) -> Result<u16, SSTableError> {
    let mut header_buffer = vec![0_u8; 7];
    fd.read_exact(&mut header_buffer)?;
    if header_buffer != constants::LSMLITE_SSTABLE_HEADER {
        return Err(SSTableError::InvalidSSTableFile);
    }

    let mut version_buffer = vec![0_u8; 2];
    fd.read_exact(&mut version_buffer)?;
    let version_arr = util::get_be_array2(version_buffer);
    Ok(u16::from_be_bytes(version_arr))
}

#[derive(Debug)]
pub struct SSTable {
    pub index: SstIndex,
    pub disk_path: PathBuf,
    // version for when SSTable file format changes.
    // Not used for now.
    #[allow(unused)]
    version: u16,
    pub(crate) size: u64,
}

impl PartialEq for SSTable {
    fn eq(&self, other: &Self) -> bool {
        self.disk_path == other.disk_path
    }
}

impl Eq for SSTable {}

impl PartialOrd for SSTable {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        if self.eq(other) {
            return Some(Ordering::Equal);
        }

        Some(self.min_key().cmp(other.min_key()))
    }
}

impl Ord for SSTable {
    fn cmp(&self, other: &Self) -> Ordering {
        self.partial_cmp(other).unwrap()
    }
}

impl SSTable {
    pub(crate) fn from_path(disk_path: PathBuf) -> Result<SSTable, SSTableError> {
        let mut fd = File::open(&disk_path)?;
        let version = validate_buffer_and_get_version(&mut fd)?;
        let index = SstIndex::from_disk_sstable(&mut fd)?;
        let size = fd.metadata()?.len();
        Ok(SSTable {
            index,
            disk_path,
            version,
            size,
        })
    }

    fn from_parts(index: SstIndex, disk_path: PathBuf, size: u64, version: u16) -> SSTable {
        SSTable {
            index,
            disk_path,
            size,
            version,
        }
    }

    pub(crate) fn get_metadata(&self) -> std::io::Result<metadata::SSTableMetadata> {
        let mut fd = File::open(&self.disk_path)?;
        let footer_offset = fd.metadata()?.len() - constants::FOOTER_SIZE;
        let footer = footer::SSTableFooter::from_disk_sstable(&mut fd, footer_offset)?;

        Ok(metadata::SSTableMetadata {
            path: self.disk_path.clone(),
            footer,
        })
    }

    pub fn min_key(&self) -> &[u8] {
        self.index.min_key()
    }

    pub fn max_key(&self) -> &[u8] {
        self.index.max_key()
    }

    pub(crate) async fn search(&self, key: &[u8]) -> Result<Blob, SSTableError> {
        let Some(offset) = self.index.get_offset_for_key(key) else {
            return Err(SSTableError::DiskRecordNotFound);
        };

        disk::read_data_block(&self.disk_path, offset, key)
    }

    pub(crate) fn from_buffer(
        trie: Trie,
        bloom_filter: BloomFilter,
        buffer: Vec<u8>,
        path: PathBuf,
    ) -> std::io::Result<SSTable> {
        encode::write_sstable_from_buffer(trie, bloom_filter, buffer, path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memtable::inner::MemtableInner;
    use crate::sstable::encode::write_memtable_to_sstable;
    use std::fs;
    use std::sync::Arc;

    fn make_memtable_with_records(records: &[(&[u8], &[u8])]) -> (MemtableInner, PathBuf) {
        let (mut table, wal_path) = MemtableInner::new_for_test();
        for (key, data) in records {
            table
                .insert_data_record(key.to_vec(), data.to_vec())
                .unwrap();
        }
        (table, wal_path)
    }

    #[tokio::test]
    async fn roundtrip_search() {
        let records: Vec<(&'static [u8], &'static [u8])> = vec![
            (b"apple", b"fruit"),
            (b"banana", b"yellow"),
            (b"cherry", b"red"),
            (b"date", b"sweet"),
            (b"elderberry", b"dark"),
        ];

        let sstable_path: PathBuf =
            format!("test_roundtrip_{:?}.sstable", std::thread::current().id()).into();

        let (table, wal_path) = make_memtable_with_records(&records);
        let arc_table = Arc::new(table);
        {
            write_memtable_to_sstable(Arc::clone(&arc_table), sstable_path.clone()).unwrap();
        }

        let _ = fs::remove_file(&wal_path);

        let sstable = SSTable::from_path(sstable_path.clone()).unwrap();

        for (key, expected_data) in &records {
            let result = sstable.search(key).await.unwrap();
            assert_eq!(result, *expected_data, "data mismatch for key {:?}", key);
        }

        assert!(matches!(
            sstable.search(b"notakey").await,
            Err(SSTableError::DiskRecordNotFound)
        ));

        let _ = fs::remove_file(&sstable_path);
    }
}
