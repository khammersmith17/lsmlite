use std::cmp::Ordering;

pub(crate) struct SSTablePosition {
    pub(crate) level: usize,
    pub(crate) level_offset: usize,
}

impl PartialOrd for SSTablePosition {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        if self == other {
            return Some(Ordering::Equal);
        }

        if self.level == other.level {
            return self.level_offset.partial_cmp(&other.level_offset);
        }

        self.level.partial_cmp(&other.level)
    }
}

impl Ord for SSTablePosition {
    fn cmp(&self, other: &Self) -> Ordering {
        self.partial_cmp(other).unwrap()
    }
}

impl PartialEq for SSTablePosition {
    fn eq(&self, other: &Self) -> bool {
        self.level == other.level && self.level_offset == other.level_offset
    }
}

impl Eq for SSTablePosition {}
