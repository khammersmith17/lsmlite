# Leveled Compaction

This document describes the design and implementation of leveled compaction for
lsmlite, replacing the flat `SSTableCache`.

---

## Overview

The leveled cache organizes SSTable files into levels of increasing size. L0
receives freshly flushed memtables and has relaxed constraints — files at L0
may have overlapping key ranges. L1 and below enforce a strict non-overlapping
key range invariant within each level. Each level has a byte budget that grows
by `level_size_multiplier` per level.

```
L0   file count trigger (e.g. 4 files)
L1   byte budget (e.g. 10 MB)
L2   byte budget (e.g. 100 MB)
L3   byte budget (e.g. 1 GB)
...
```

Levels are created lazily as data accumulates. There is no hardcoded maximum
depth.

---

## Configuration

```rust
pub struct LevelConfig {
    /// Number of L0 files that triggers L0 compaction.
    pub l0_compaction_trigger: usize,
    /// Total byte budget for L1. Each subsequent level is
    /// l1_max_bytes * level_size_multiplier^(level - 1).
    pub l1_max_bytes: u64,
    /// Size multiplier between levels (e.g. 10).
    pub level_size_multiplier: u64,
    /// Target size for a single SSTable file produced by compaction (e.g. 4 MB).
    pub target_file_size: u64,
}
```

The byte budget for level N (N >= 1):

```
max_bytes(N) = l1_max_bytes * level_size_multiplier^(N - 1)
```

---

## SSTable File Naming

Level membership is encoded in the filename so the leveled cache can be
reconstructed on restart without a separate manifest file.

```
lsmlite.L{level}.{timestamp_nanos}.sstable
```

Examples:

```
lsmlite.L0.1700000000000000000.sstable
lsmlite.L1.1700000000000000001.sstable
lsmlite.L2.1700000000000000002.sstable
```

The timestamp is nanoseconds since the Unix epoch, used to establish ordering
within L0 (newest first) and to disambiguate files produced by the same
compaction run.

Parsing on restart:

- Split on `.`
- Field 1: `L{N}` → parse level number N
- Field 2: timestamp as u128

---

## Data Structures

### SSTable

`SSTable` gains two fields to support key range queries at L1+:

```rust
pub struct SSTable {
    pub index: SstIndex,
    pub fd: File,
    pub min_key: Blob,
    pub max_key: Blob,
    version: u16,
}
```

`min_key` and `max_key` are derived on load by reading the first and last keys
from the trie. The trie is built in inorder (sorted) traversal during flush, so
the minimum key is the first key inserted and the maximum is the last. These can
be stored explicitly in the SSTable footer or re-derived from the trie on open.
Re-deriving on open is simpler and avoids a footer format change.

### LeveledCache

```rust
pub struct LeveledCache {
    /// L0 files, ordered newest first.
    l0: Vec<Arc<Mutex<SSTable>>>,
    /// L1+ files. levels[0] = L1, levels[1] = L2, etc.
    /// Files within each level are sorted by min_key ascending.
    levels: Vec<Vec<Arc<Mutex<SSTable>>>>,
    pub config: LevelConfig,
    /// Per-level cursor for round-robin compaction file selection.
    /// last_compacted_key[i] corresponds to levels[i] (L1+).
    last_compacted_key: Vec<Option<Blob>>,
}
```

---

## Write Path

Unchanged from the current design. Memtable flushes produce a new SSTable file
named at L0. The file is pushed to the front of `l0`. After insertion the L0
file count is checked against `l0_compaction_trigger`.

---

## Read Path

1. Check all L0 files newest-first. Because L0 files may have overlapping key
   ranges, every L0 file must be checked. Stop if a hit or tombstone is found.
2. For each level L1, L2, ... (ascending):
   - Binary search the level's file list by key range (`min_key`, `max_key`) to
     find the at-most-one file that could contain the key.
   - If found, check bloom filter then trie. Stop if a hit or tombstone is
     found.
3. Return `DiskRecordNotFound` if no level produced a result.

Binary search at L1+ is possible because files within a level are sorted by
`min_key` and have non-overlapping ranges. A file `f` can contain key `k` only
if `f.min_key <= k <= f.max_key`.

---

## Compaction Algorithm

### L0 Compaction

Triggered when `l0.len() >= l0_compaction_trigger`.

1. Take all L0 files.
2. Find all files in L1 whose key range overlaps the union of all L0 key ranges.
3. N-way merge all L0 files and the overlapping L1 files together. Newest record
   wins on duplicate keys (L0 files are newer than L1 files; within L0, lower
   index = newer).
4. Feed merged output into `CompactionWriter`, which splits into new SSTable
   files every `target_file_size` bytes. Output files are named at L1.
5. `sync_data()` all output files.
6. Queue consumed L0 files and consumed L1 files for deletion.
7. Insert new output files into L1 in sorted `min_key` order.
8. Check if L1 now exceeds its byte budget. If so, run L1 compaction and
   continue queueing source files for deletion before updating cache state.
9. After the full cascade completes, update the cache state and delete all
   queued source files.

### L1+ Compaction

Triggered when the total bytes in level N exceed `max_bytes(N)`.

1. Select one file from level N using round-robin (see below).
2. Find all files in level N+1 whose key range overlaps the selected file.
3. N-way merge the selected file with the overlapping level N+1 files. The level
   N file is newer and wins on duplicate keys.
4. Feed merged output into `CompactionWriter`, splitting every `target_file_size`
   bytes. Output files are named at level N+1.
5. `sync_data()` all output files.
6. Queue the selected level N file and the consumed level N+1 files for deletion.
7. Update `last_compacted_key` for level N to the `max_key` of the selected file.
8. Check if level N+1 now exceeds its byte budget. If so, continue the cascade,
   queuing further source files for deletion.
9. After the full cascade completes, update the cache state for all affected
   levels and delete all queued source files.

### Round-Robin File Selection

Each level tracks `last_compacted_key: Option<Blob>`. On each trigger:

- Find the first file in the level whose `min_key > last_compacted_key`.
- If no such file exists (wrapped around), pick the first file in the level.
- Update `last_compacted_key` to the selected file's `max_key` after compaction.

This distributes compaction evenly across the key space and prevents any key
range from being permanently skipped.

---

## CompactionWriter Changes

The current `CompactionWriter` produces a single output file. For leveled
compaction it must support splitting output across multiple files at
`target_file_size` byte boundaries.

```rust
pub struct CompactionWriter {
    current_fd: File,
    current_filename: PathBuf,
    current_size: u64,
    output_level: usize,
    target_file_size: u64,
    trie: Trie,
    bloom_filter: BloomFilter,
    write_buffer: Vec<u8>,
    disk_offset: u64,
    completed_files: Vec<PathBuf>,
}
```

When `disk_offset` reaches `target_file_size` after writing a record:

1. Flush `write_buffer` to `current_fd`.
2. Finalize the current file: write trie, bloom filter, footer. Close fd.
3. Push `current_filename` onto `completed_files`.
4. Open a new file named `lsmlite.L{output_level}.{ts}.sstable`.
5. Reset `trie`, `bloom_filter`, `write_buffer`, `disk_offset` to initial state.

`finish()` returns `Vec<PathBuf>` — all output files produced.

---

## Restart / Recovery

On startup, scan the working directory for `lsmlite.L*.*.sstable` files:

1. Parse level N and timestamp from each filename.
2. Open each file (loads trie, bloom filter, derives `min_key`/`max_key`).
3. Slot into `LeveledCache`:
   - Level 0 files → `l0`, sorted by timestamp descending (newest first).
   - Level N files → `levels[N-1]`, sorted by `min_key` ascending.
4. Initialize `last_compacted_key` to `None` for all levels.

WAL recovery is unchanged — WAL files are replayed into the active memtable
before the leveled cache is consulted.

---

## Crash Safety

The filename-based approach has one edge case: a crash mid-compaction can leave
both the source files and partially written output files on disk.

### Write-then-delete ordering

Compaction output files use `sync_data()` (fdatasync) rather than `flush()` to
ensure data reaches disk before source files are removed. `flush()` only drains
the userspace write buffer into the kernel — it gives no guarantee that data
survives a power loss. `sync_data()` forces the kernel buffer to disk.

The WAL does not require `sync_data()` — it already accepts up to 400 ms / 64 KB
of potential data loss by design, so draining the userspace buffer with `flush()`
is sufficient there.

### Cascade deletion

In a multi-level cascade (L0 → L1 → L2 → ...), source files must not be deleted
until all output files across the entire cascade are written and fsynced. Deleting
source files level-by-level as the cascade progresses creates a window where a
crash leaves a level missing both its source file (deleted) and its replacement
output (not yet written at the next level).

The correct approach is to queue all source files for deletion throughout the
cascade and only perform the deletions after all output files are fsynced and the
cache state is updated:

```rust
let mut files_to_delete: Vec<PathBuf> = Vec::new();

// L0 → L1
let (new_l1_files, consumed_l0) = compact_l0_into_l1();
files_to_delete.extend(consumed_l0);

// L1 → L2 if needed
if l1_over_budget() {
    let (new_l2_files, consumed_l1) = compact_l1_into_l2();
    files_to_delete.extend(consumed_l1);
}

// ... cascade continues

// All output fsynced — now update cache then delete source files
update_cache_levels();
for path in files_to_delete {
    remove_file(path)?;
}
```

On restart, if output files and their source files both exist for an overlapping
key range at the same or adjacent levels, the source files are treated as
authoritative (they have older timestamps) and the partial output files are
deleted. This is safe because source files are only deleted after all output files
across the full cascade are written and fsynced.

---

## Compaction Background Task

The existing `sstable_background` task is extended to handle cascading
compaction:

```
loop:
  receive CompactionSignal

  match signal:
    LoadSSTable(path, level=0):
      add file to l0
      if l0.len() >= l0_compaction_trigger:
        run_l0_compaction()
        check_and_cascade(level=1)

    Shutdown:
      return

fn check_and_cascade(level):
  if total_bytes(level) > max_bytes(level):
    run_ln_compaction(level)
    check_and_cascade(level + 1)
```

Each cascade step is synchronous within the background task — L0 compaction
completes before L1 is checked, and so on. This keeps the implementation simple
and avoids concurrent compactions at multiple levels modifying the same cache
simultaneously.
