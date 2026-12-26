use super::SSTableArtifact;
use std::collections::BTreeMap;
use std::path::PathBuf;

struct MoveFile {
    current: PathBuf,
    new_level: usize,
}

impl MoveFile {
    fn apply(self, artifact: SSTableArtifact) -> SSTableArtifact {
        let new_name = format!("lsmlite.{}.{}.sstable", self.new_level, artifact.ts);
        let new_path = self.current.with_file_name(&new_name);

        std::fs::rename(&self.current, &new_path)
            .expect("Unable to rename SSTable file during reconciliation");

        SSTableArtifact {
            filename: new_path,
            level: self.new_level,
            ts: artifact.ts,
        }
    }
}

/// Takes the currnet on disk state and compresses the levels. This aims to ensure that there are
/// no empty levels in the cache. Level 0 is not considered here.
///
/// If any levels need to be promoted, the on disk files are renamed and moved.
///
/// At this point, the level map should be consistent and compact.
pub(crate) fn reconcile_level_map(level_map: &mut BTreeMap<usize, Vec<SSTableArtifact>>) {
    let occupied_levels: Vec<usize> = level_map
        .keys()
        .filter(|l| **l > 0_usize)
        .map(|&l| l)
        .collect();

    for (new_level, old_level) in (1..).zip(occupied_levels.into_iter()) {
        if new_level == old_level {
            continue;
        }
        let artifacts = level_map.remove(&old_level).unwrap();

        // Map the old level to the new level. Renaming the on disk path.
        let renamed = artifacts
            .into_iter()
            .map(|a| {
                MoveFile {
                    current: a.filename.clone(),
                    new_level,
                }
                .apply(a)
            })
            .collect();

        level_map.insert(new_level, renamed);
    }
}
