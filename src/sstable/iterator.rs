use super::metadata::SSTableMetadata;
use crate::constants;
use crate::disk::decode;
use crate::memtable::record::Record;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};

pub struct SSTableIterator {
    buffer: Vec<u8>,
    offset: usize,
}

impl SSTableIterator {
    pub(crate) fn new_from_sstable_metadata(
        metadata: &SSTableMetadata,
    ) -> std::io::Result<SSTableIterator> {
        let SSTableMetadata { path, footer, .. } = metadata;
        let mut fd = File::open(path)?;

        let data_block_size = footer.index_block_start - constants::HEADER_SIZE;

        // Seek past header.
        fd.seek(SeekFrom::Start(constants::HEADER_SIZE))?;
        let mut buffer = vec![0_u8; data_block_size as usize];
        fd.read_exact(&mut buffer)?;
        Ok(SSTableIterator {
            buffer,
            offset: 0_usize,
        })
    }
}

impl Iterator for SSTableIterator {
    type Item = Record;
    fn next(&mut self) -> Option<Self::Item> {
        if self.offset >= self.buffer.len() {
            return None;
        }

        decode::decode_disk_record(&self.buffer, &mut self.offset)
    }
}

pub(crate) fn compaction_iterators_from_metadata(
    meta: &[SSTableMetadata],
) -> std::io::Result<Vec<SSTableIterator>> {
    let mut iterators = Vec::with_capacity(meta.len());

    for m in meta.iter() {
        iterators.push(SSTableIterator::new_from_sstable_metadata(&m)?);
    }

    Ok(iterators)
}
