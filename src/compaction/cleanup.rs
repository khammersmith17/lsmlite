use std::fs::remove_file;
use std::path::PathBuf;

pub(super) fn remove_stale_sstables(paths: Vec<PathBuf>) {
    for path in paths.into_iter() {
        cleanup(path);
    }
}

fn cleanup(stale_path: PathBuf) {
    remove_file(stale_path).expect("Unable to remove stale SSTable file from disk")
}
