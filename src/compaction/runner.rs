use super::writer::CompactionWriter;
use crate::memtable::record::{Record, RecordType};
use crate::sstable::{
    SSTable,
    cache::SSTableCache,
    iterator::{SSTableIterator, compaction_iterators_from_metadata},
    metadata::SSTableMetadata,
    position::SSTablePosition,
};
use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;

#[derive(PartialEq, Eq)]
struct HeapNode {
    record: Record,
    table_idx: usize,
}

impl PartialOrd for HeapNode {
    // First compare on key.
    // If key is the same, the large key wins here (Reverse in BinaryHeap implementation).
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.record.cmp_key(&other.record))
    }
}

impl Ord for HeapNode {
    fn cmp(&self, other: &Self) -> Ordering {
        let ord = self.record.cmp_key(&other.record);
        match ord {
            Ordering::Equal => self.table_idx.cmp(&other.table_idx),
            _ => ord,
        }
    }
}

impl HeapNode {
    fn new(record: Record, table_idx: usize) -> HeapNode {
        HeapNode { record, table_idx }
    }
}

/*
* Generate iterators for all tables currently cached.
*
* Seed heap with one record per table.
*
* while heap not empty:
*   pop the smallest node
*
*   clear any nodes from the heap that have the same key
*   cleared nodes are replaced with the next node from the same table
*
*   smallest node is written to compaction writer
*
*   next node is taken from the iterator for the flushed node.
*
* Finish writing SSTable file.
* Load next in memory SSTable.
* Replace all cache SSTables with the compact SSTable.
* Remove all stale SSTable disk files.
* */

pub(crate) fn run_compaction_job(
    mut table_iters: Vec<SSTableIterator>,
    max_table_size: u64,
    target_level: usize,
) -> std::io::Result<Vec<SSTable>> {
    let mut writer = CompactionWriter::new(table_iters.len(), max_table_size, target_level)
        .expect("Unable to open SSTable file for CompactionWriter");
    let mut heap: BinaryHeap<Reverse<HeapNode>> = BinaryHeap::new();

    // Initially hydrate the heap with at most 1 node per SSTable file.
    for (i, sstable) in table_iters.iter_mut().enumerate() {
        if let Some(record) = sstable.next() {
            let heap_node = HeapNode::new(record, i);
            heap.push(Reverse(heap_node));
        }
    }

    while !heap.is_empty() {
        let Some(Reverse(smallest)) = heap.pop() else {
            break;
        };

        let smallest_key = &smallest.record.key();

        while let Some(record_ref) = heap.peek() {
            let inner_ref = &record_ref.0;
            if &inner_ref.record.key() != smallest_key {
                break;
            }
            let table_idx = inner_ref.table_idx;

            heap.pop().unwrap();
            if let Some(record) = table_iters[table_idx].next() {
                let heap_node = HeapNode::new(record, table_idx);
                heap.push(Reverse(heap_node));
            }
        }

        let HeapNode {
            record: disk_record,
            table_idx,
        } = smallest;

        if matches!(disk_record.record_type(), RecordType::Data) {
            let _ = writer.push(disk_record);
        }

        if let Some(record) = table_iters[table_idx].next() {
            heap.push(Reverse(HeapNode::new(record, table_idx)));
        }
    }

    writer.finish()
}
