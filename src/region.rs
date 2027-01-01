// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use derive_new::new;

use crate::proto::metapb;
use crate::Error;
use crate::Key;
use crate::Result;

/// The ID of a region
pub type RegionId = u64;
/// The ID of a store
pub type StoreId = u64;

/// The ID and version information of a region.
#[derive(Eq, PartialEq, Hash, Clone, Default, Debug)]
pub struct RegionVerId {
    /// The ID of the region
    pub id: RegionId,
    /// Conf change version, auto increment when add or remove peer
    pub conf_ver: u64,
    /// Region version, auto increment when split or merge
    pub ver: u64,
}

/// Information about a TiKV region and its leader.
///
/// In TiKV all data is partitioned by range. Each partition is called a region.
#[derive(new, Clone, Default, Debug, PartialEq)]
pub struct RegionWithLeader {
    pub region: metapb::Region,
    pub leader: Option<metapb::Peer>,
}

impl Eq for RegionWithLeader {}

impl RegionWithLeader {
    pub fn contains(&self, key: &Key) -> bool {
        let key: &[u8] = key.into();
        let start_key = &self.region.start_key;
        let end_key = &self.region.end_key;
        key >= start_key.as_slice() && (key < end_key.as_slice() || end_key.is_empty())
    }

    /// Whether the keys right before `key` are in the region, which may end with `key`.
    pub fn contains_before(&self, key: &Key) -> bool {
        let key: &[u8] = key.into();
        let start_key = &self.region.start_key;
        let end_key = &self.region.end_key;
        key > start_key.as_slice() && (key <= end_key.as_slice() || end_key.is_empty())
    }

    pub fn start_key(&self) -> Key {
        self.region.start_key.to_vec().into()
    }

    pub fn end_key(&self) -> Key {
        self.region.end_key.to_vec().into()
    }

    pub fn range(&self) -> (Key, Key) {
        (self.start_key(), self.end_key())
    }

    pub fn ver_id(&self) -> RegionVerId {
        let region = &self.region;
        let epoch = region.region_epoch.as_ref().unwrap();
        RegionVerId {
            id: region.id,
            conf_ver: epoch.conf_ver,
            ver: epoch.version,
        }
    }

    pub fn id(&self) -> RegionId {
        self.region.id
    }

    pub fn get_store_id(&self) -> Result<StoreId> {
        self.leader
            .as_ref()
            .cloned()
            .ok_or_else(|| Error::LeaderNotFound {
                region: self.ver_id(),
            })
            .map(|s| s.store_id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_region_has_the_keys_before_its_end_but_none_before_its_start() {
        let region = |start: &[u8], end: &[u8]| {
            let region = metapb::Region {
                start_key: start.to_vec(),
                end_key: end.to_vec(),
                ..Default::default()
            };
            RegionWithLeader::new(region, None)
        };
        let (first, middle, last) = (region(b"", b"d"), region(b"d", b"g"), region(b"g", b""));
        for (key, in_first, in_middle, in_last) in [
            ("a", true, false, false),
            ("d", true, false, false),
            ("d\0", false, true, false),
            ("g", false, true, false),
            ("h", false, false, true),
        ] {
            let key = Key::from(key.to_owned());
            assert_eq!(first.contains_before(&key), in_first, "{key:?}");
            assert_eq!(middle.contains_before(&key), in_middle, "{key:?}");
            assert_eq!(last.contains_before(&key), in_last, "{key:?}");
        }
        // Nothing comes before the empty key.
        assert!(!first.contains_before(&Key::EMPTY));
    }
}
