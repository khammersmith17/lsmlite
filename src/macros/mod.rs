#[macro_export]
macro_rules! unpack_table_search {
    ($expr:expr) => {
        match $expr {
            Ok(value) => return Ok(value),
            Err(SSTableError::Tombstone) => return Err(SSTableError::Tombstone),
            _ => {}
        }
    };
}
