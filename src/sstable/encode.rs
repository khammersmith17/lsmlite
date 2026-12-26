use crate::constants;
use crate::memtable::inner::MemtableInner;
use crate::ssindex::{SstIndex, trie::Trie};
use crate::sstable::{SSTable, bloom_filter::BloomFilter};
use std::fs::File;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;

pub(crate) fn encode_footer(
    index_block_start: u64,
    index_block_count: u64,
    bloom_filter_start: u64,
) -> Vec<u8> {
    let mut buffer = vec![0_u8; constants::FOOTER_SIZE as usize];
    buffer[..8].copy_from_slice(&index_block_start.to_be_bytes());
    buffer[8..16].copy_from_slice(&index_block_count.to_be_bytes());
    buffer[16..24].copy_from_slice(&bloom_filter_start.to_be_bytes());
    buffer
}

fn encode_sstable_metadata(
    fd: &mut File,
    trie: &Trie,
    bloom_filter: &BloomFilter,
    mut data_size: u64,
) -> std::io::Result<u64> {
    let index_block_start = data_size;
    let index_block_buffer = trie.serialize();
    let index_block_buffer_size = index_block_buffer.len() as u64;

    data_size += index_block_buffer_size;
    let index_block_len = index_block_buffer.len();
    let bloom_filter_start = index_block_start + index_block_buffer_size;

    let _ = fd.write(&index_block_buffer)?;
    let bloom_filter_buffer = bloom_filter.serialize();
    data_size += bloom_filter_buffer.len() as u64;

    let _ = fd.write(&bloom_filter_buffer)?;
    let footer = encode_footer(
        index_block_start as u64,
        index_block_len as u64,
        bloom_filter_start as u64,
    );
    data_size += footer.len() as u64;
    fd.write(&footer)?;
    Ok(data_size)
}

pub(crate) fn write_sstable_from_buffer(
    trie: Trie,
    bloom_filter: BloomFilter,
    buffer: Vec<u8>,
    path: PathBuf,
) -> std::io::Result<SSTable> {
    let mut fd = File::create_new(&path).expect("Unable to create new SSTable file");
    fd.write_all(&constants::LSMLITE_SSTABLE_HEADER)?;
    fd.write_all(&constants::V0_HEADER.to_be_bytes())?;
    fd.write_all(&buffer)?;

    let data_block_end = constants::HEADER_SIZE + buffer.len() as u64;
    let disk_size = encode_sstable_metadata(&mut fd, &trie, &bloom_filter, data_block_end)?;

    let trie_ends = trie.ends();
    let index = SstIndex::from_parts(trie_ends, trie, bloom_filter, data_block_end);
    Ok(SSTable::from_parts(index, path, disk_size, constants::V0_HEADER))
}

pub(crate) fn write_memtable_to_sstable(
    table: Arc<MemtableInner>,
    path: PathBuf,
) -> std::io::Result<SSTable> {
    /*
     * Allocate an entire buffer of total size + number of records * 4 for variants.
     * DFS inorder to insert records in sorted order
     * */
    let mut fd = File::create_new(&path)?;
    let mut disk_size = constants::HEADER_SIZE;
    let mut trie = Trie::new(table.arena.len());
    let mut bloom_filter = BloomFilter::new(table.arena.len());
    let _ = fd.write(&constants::LSMLITE_SSTABLE_HEADER)?;
    let _ = fd.write(&constants::V0_HEADER.to_be_bytes())?;

    inorder_flush(
        Arc::clone(&table),
        &mut fd,
        table.root_node,
        &mut disk_size,
        &mut trie,
        &mut bloom_filter,
    )?;

    let data_block_end = disk_size;
    let disk_size = encode_sstable_metadata(&mut fd, &trie, &bloom_filter, data_block_end)?;

    let trie_ends = trie.ends();
    let index = SstIndex::from_parts(trie_ends, trie, bloom_filter, data_block_end);
    Ok(SSTable::from_parts(index, path, disk_size, 0_u16))
}

fn inorder_flush(
    table: Arc<MemtableInner>,
    fd: &mut File,
    node_idx_opt: Option<usize>,
    disk_size: &mut u64,
    trie: &mut Trie,
    bloom_filter: &mut BloomFilter,
) -> std::io::Result<()> {
    let Some(node_idx) = node_idx_opt else {
        return Ok(());
    };

    inorder_flush(
        Arc::clone(&table),
        fd,
        table.arena[node_idx].left,
        disk_size,
        trie,
        bloom_filter,
    )?;
    {
        // flush current node
        let current_node = &table.arena[node_idx];
        let record_offset = *disk_size;
        let disk_record = current_node.copy_record();
        bloom_filter.insert(&current_node.key());
        *disk_size += disk_record.len() as u64;

        trie.insert(current_node.key(), record_offset);
        let _ = fd.write(&disk_record)?;
    }
    inorder_flush(
        Arc::clone(&table),
        fd,
        table.arena[node_idx].right,
        disk_size,
        trie,
        bloom_filter,
    )?;

    Ok(())
}
