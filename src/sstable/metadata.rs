use crate::sstable::footer::SSTableFooter;
use std::path::PathBuf;

pub(crate) struct SSTableMetadata {
    pub(crate) path: PathBuf,
    pub(crate) level: usize,
    pub(crate) footer: SSTableFooter,
}
