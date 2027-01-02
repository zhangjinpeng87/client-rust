// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Tests of the pages that a snapshot reads from one region each.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;

use super::ScanPage;
use super::ScanPageOptions;
use crate::mock::MockKvClient;
use crate::mock::MockPdClient;
use crate::proto::errorpb;
use crate::proto::kvrpcpb;
use crate::proto::metapb;
use crate::proto::pdpb::Timestamp;
use crate::region::RegionWithLeader;
use crate::region::StoreId;
use crate::request::EncodeKeyspace;
use crate::request::KeyMode;
use crate::request::Keyspace;
use crate::transaction::Transaction;
use crate::transaction::TransactionOptions;
use crate::BoundRange;
use crate::Error;
use crate::Key;
use crate::KvPair;
use crate::Result;

const IN_KEYSPACE: Keyspace = Keyspace::Enable { keyspace_id: 7 };
const FORWARD: ScanPageOptions = ScanPageOptions {
    limit: 3,
    key_only: false,
    reverse: false,
    background: false,
};
const REVERSE: ScanPageOptions = ScanPageOptions {
    reverse: true,
    ..FORWARD
};

/// Takes the place of the response of the n-th scan request, which a store gets.
type Interruption =
    Box<dyn Fn(usize, StoreId) -> Option<Result<kvrpcpb::ScanResponse>> + Send + Sync>;

/// A cluster whose regions are split at some keys.
struct Cluster {
    keyspace: Keyspace,
    data: BTreeMap<Vec<u8>, Vec<u8>>,
    /// Where regions begin, and how often one was split.
    splits: Mutex<(Vec<Vec<u8>>, u64)>,
    /// The stores with the voters of each region, and the one that PD and the region cache take
    /// for the leader's.
    voters: Vec<StoreId>,
    leader: Mutex<StoreId>,
    /// The bounds and the limits of the scan requests.
    requests: Mutex<Vec<(String, String, u32)>>,
    /// The stores that got them.
    asked: Mutex<Vec<StoreId>>,
    /// Whether the requests were to let others go first, and to leave the block cache alone.
    background: Mutex<Vec<(bool, bool)>>,
    interruption: Interruption,
}

impl Cluster {
    /// With the keys `k00` to `k19`, and regions that begin with `splits`.
    fn new(keyspace: Keyspace, splits: &[&str]) -> Cluster {
        let encode = |key: &str| Vec::from(encoded(key, keyspace));
        let pair = |i| (encode(&format!("k{i:02}")), format!("v{i}").into_bytes());
        Cluster {
            keyspace,
            data: (0..20).map(pair).collect(),
            splits: Mutex::new((splits.iter().map(|key| encode(key)).collect(), 0)),
            voters: vec![1],
            leader: Mutex::new(1),
            requests: Mutex::default(),
            asked: Mutex::default(),
            background: Mutex::default(),
            interruption: Box::new(|_, _| None),
        }
    }

    fn interrupted(
        mut self,
        by: impl Fn(usize, StoreId) -> Option<Result<kvrpcpb::ScanResponse>> + Send + Sync + 'static,
    ) -> Cluster {
        self.interruption = Box::new(by);
        self
    }

    fn with_voters(mut self, voters: [StoreId; 3]) -> Cluster {
        self.leader = Mutex::new(voters[0]);
        self.voters = voters.into();
        self
    }

    fn split(&self, key: &str) {
        let mut splits = self.splits.lock().unwrap();
        splits.0.push(encoded(key, self.keyspace).into());
        splits.0.sort();
        splits.1 += 1;
    }

    fn region(&self, belongs: impl Fn(&RegionWithLeader) -> bool) -> Result<RegionWithLeader> {
        let splits = self.splits.lock().unwrap();
        let (starts, version) = &*splits;
        let bound = |i: usize| starts.get(i).cloned().unwrap_or_default();
        let regions = (0..=starts.len()).map(|i| metapb::Region {
            id: i as u64 + 1,
            start_key: if i == 0 { vec![] } else { bound(i - 1) },
            end_key: bound(i),
            region_epoch: Some(metapb::RegionEpoch {
                conf_ver: 0,
                version: *version,
            }),
            peers: self.voters.iter().map(|store| peer(*store)).collect(),
            ..Default::default()
        });
        regions
            .map(|region| RegionWithLeader::new(region, Some(peer(*self.leader.lock().unwrap()))))
            .find(belongs)
            .ok_or_else(|| Error::StringError("no region".to_owned()))
    }

    fn scan(&self, scan: &kvrpcpb::ScanRequest) -> Result<kvrpcpb::ScanResponse> {
        // In reverse, a request goes from its start key down to its end key.
        let (lower, upper) = match scan.reverse {
            true => (&scan.end_key, &scan.start_key),
            false => (&scan.start_key, &scan.end_key),
        };
        let mut requests = self.requests.lock().unwrap();
        let readable = |key: &[u8]| {
            let encoded = !key.is_empty() && self.keyspace != Keyspace::Disable;
            String::from_utf8_lossy(&key[if encoded { 4 } else { 0 }..]).into_owned()
        };
        requests.push((readable(lower), readable(upper), scan.limit));
        let context = scan.context.as_ref().unwrap();
        assert!(!context.replica_read, "only the leader may answer");
        let low = context.priority == kvrpcpb::CommandPri::Low as i32;
        let mut background = self.background.lock().unwrap();
        background.push((low, context.not_fill_cache));
        let store = context.peer.as_ref().unwrap();
        self.asked.lock().unwrap().push(store.store_id);
        if let Some(response) = (self.interruption)(requests.len(), store.store_id) {
            return response;
        }
        let region = self.region(|region| region.contains(&lower.clone().into()))?;
        let end: Vec<u8> = region.end_key().into();
        assert!(
            end.is_empty() || !upper.is_empty() && *upper <= end,
            "the request is for one region"
        );
        let in_range = |key: &[u8]| key >= &lower[..] && (upper.is_empty() || key < &upper[..]);
        let pair = |(key, value): (&Vec<u8>, &Vec<u8>)| kvrpcpb::KvPair {
            key: key.clone(),
            value: if scan.key_only { vec![] } else { value.clone() },
            ..Default::default()
        };
        let mut pairs: Vec<_> = self.data.iter().filter(|(key, _)| in_range(key)).collect();
        if scan.reverse {
            pairs.reverse();
        }
        pairs.truncate(scan.limit as usize);
        Ok(kvrpcpb::ScanResponse {
            pairs: pairs.into_iter().map(pair).collect(),
            ..Default::default()
        })
    }
}

fn peer(store_id: StoreId) -> metapb::Peer {
    metapb::Peer {
        id: store_id + 100,
        store_id,
        ..Default::default()
    }
}

fn encoded(key: &str, keyspace: Keyspace) -> Key {
    Key::from(key.to_owned()).encode_keyspace(keyspace, KeyMode::Txn)
}

/// A snapshot of the cluster, as [`crate::Snapshot`] holds it.
fn snapshot(cluster: &Arc<Cluster>) -> Transaction<MockPdClient> {
    let (kv, by_key, by_end) = (cluster.clone(), cluster.clone(), cluster.clone());
    let cache = cluster.clone();
    let dispatch = move |req: &dyn Any| -> Result<Box<dyn Any>> {
        if let Some(scan) = req.downcast_ref::<kvrpcpb::ScanRequest>() {
            return Ok(Box::new(kv.scan(scan)?));
        }
        // What a reader asks about the transaction that has locked a key.
        if req.is::<kvrpcpb::CheckTxnStatusRequest>() {
            return Ok(Box::new(kvrpcpb::CheckTxnStatusResponse {
                commit_version: 5,
                ..Default::default()
            }));
        }
        assert!(req.is::<kvrpcpb::ResolveLockRequest>());
        Ok(Box::<kvrpcpb::ResolveLockResponse>::default())
    };
    let pd = MockPdClient::new(MockKvClient::with_dispatch_hook(dispatch))
        .with_region_for_key_hook(move |key| by_key.region(|region| region.contains(key)))
        .with_region_for_end_key_hook(move |key| {
            by_end.region(|region| region.contains_before(key))
        })
        .with_update_leader_hook(move |_, leader| {
            *cache.leader.lock().unwrap() = leader.store_id;
            Ok(())
        });
    Transaction::new(
        Timestamp::default(),
        Arc::new(pd),
        TransactionOptions::new_optimistic().read_only(),
        cluster.keyspace,
    )
}

fn keys(pairs: &[KvPair]) -> Vec<String> {
    let key = |pair: &KvPair| String::from_utf8(pair.key().clone().into()).unwrap();
    pairs.iter().map(key).collect()
}

/// The bounds of what a page leaves to read.
fn rest(page: &ScanPage) -> Option<(String, String)> {
    let text = |key: Key| String::from_utf8(key.into()).unwrap();
    let (start, end) = page.rest.clone()?.into_keys();
    Some((text(start), text(end.unwrap_or_default())))
}

fn some(start: &str, end: &str) -> Option<(String, String)> {
    Some((start.to_owned(), end.to_owned()))
}

fn range(start: &str, end: &str) -> BoundRange {
    (start.to_owned()..end.to_owned()).into()
}

/// Every pair of the range, page by page.
async fn all_pages(
    cluster: &Arc<Cluster>,
    range: BoundRange,
    options: ScanPageOptions,
) -> Result<Vec<KvPair>> {
    let mut snapshot = snapshot(cluster);
    let (mut pairs, mut rest) = (Vec::new(), Some(range));
    while let Some(range) = rest {
        let requests = cluster.requests.lock().unwrap().len();
        assert!(requests < 10_000, "the scan does not end: {range:?}");
        let page = snapshot.scan_page(range, options).await?;
        pairs.extend(page.pairs);
        rest = page.rest;
    }
    Ok(pairs)
}

#[rstest::rstest]
#[tokio::test]
async fn pages_add_up_to_the_range(
    #[values(Keyspace::Disable, IN_KEYSPACE)] keyspace: Keyspace,
    #[values(false, true)] reverse: bool,
    #[values(false, true)] key_only: bool,
) {
    // One region, regions of one to nine pairs, and regions without any.
    let all_splits: [&[&str]; 4] = [
        &[],
        &["k10"],
        &["k00", "k01", "k05", "k05a", "k05b", "k14", "k19a"],
        &["a", "b", "c", "x", "y"],
    ];
    for splits in all_splits {
        let cluster = Arc::new(Cluster::new(keyspace, splits));
        for (start, end) in [
            ("a", "z"),
            ("k05", "k14"),
            ("k05a", "k05b"),
            ("k07", "k07"),
            ("k08", "k08\0"),
            ("k10", "k16x"),
        ] {
            let in_range = |i: &u32| (start..end).contains(&&format!("k{i:02}")[..]);
            let pair = |i: u32| {
                let value = if key_only {
                    String::new()
                } else {
                    format!("v{i}")
                };
                KvPair::new(format!("k{i:02}"), value)
            };
            let mut expected: Vec<KvPair> = (0..20).filter(in_range).map(pair).collect();
            if reverse {
                expected.reverse();
            }
            for limit in [1, 2, 9, 100] {
                let options = ScanPageOptions {
                    limit,
                    key_only,
                    reverse,
                    background: false,
                };
                let found = all_pages(&cluster, range(start, end), options).await;
                assert_eq!(found.unwrap(), expected, "{splits:?} {start} {end} {limit}");
            }
        }
    }
}

/// Also when a request is sent again, as it is here after the region was split.
#[tokio::test]
async fn background_pages_let_other_requests_go_first() {
    let split = |n, _| {
        let error = errorpb::Error {
            epoch_not_match: Some(errorpb::EpochNotMatch::default()),
            ..Default::default()
        };
        (n == 1).then(|| {
            Ok(kvrpcpb::ScanResponse {
                region_error: Some(error),
                ..Default::default()
            })
        })
    };
    let cluster = Arc::new(Cluster::new(IN_KEYSPACE, &["k10"]).interrupted(split));
    for background in [false, true] {
        cluster.background.lock().unwrap().clear();
        let options = ScanPageOptions {
            background,
            ..FORWARD
        };
        let found = all_pages(&cluster, range("k00", "k05"), options).await;
        assert_eq!(found.unwrap().len(), 5);
        let sent = cluster.background.lock().unwrap().clone();
        assert!(sent.len() >= 2);
        assert!(sent.iter().all(|s| *s == (background, background)));
    }
}

/// A zero byte at the end of a key is part of it, also of the shortest one.
#[rstest::rstest]
#[tokio::test]
async fn bounds_of_zero_bytes_are_keys_like_others(
    #[values(Keyspace::Disable, IN_KEYSPACE)] keyspace: Keyspace,
    #[values(&[], &["\0"], &["\0\0", "k03\0"])] splits: &[&str],
) {
    let stored = ["", "\0", "\0\0", "\0k", "k", "k\0", "k\0\0"];
    let mut cluster = Cluster::new(keyspace, splits);
    let value = |key: &str| (encoded(key, keyspace).into(), key.as_bytes().to_vec());
    cluster.data = stored.map(value).into();
    let cluster = Arc::new(cluster);
    for start in stored {
        // An empty end key means no end.
        for end in [&stored[1..], &["k\0\0\0", "l"]].concat() {
            let mut expected: Vec<&str> = stored.to_vec();
            expected.retain(|key| (start..end).contains(key));
            for (options, limit) in [(FORWARD, 1), (FORWARD, 3), (REVERSE, 1), (REVERSE, 3)] {
                let options = ScanPageOptions { limit, ..options };
                let found = all_pages(&cluster, range(start, end), options).await;
                let mut found = keys(&found.unwrap());
                if options.reverse {
                    found.reverse();
                }
                assert_eq!(found, expected, "{start:?} {end:?} {options:?}");
            }
            if start <= end {
                let mut snapshot = snapshot(&cluster);
                let mut scanner = snapshot.scanner(range(start, end)).await.unwrap();
                let mut found = Vec::new();
                while let Some(pair) = scanner.next().await.unwrap() {
                    found.push(pair);
                }
                assert_eq!(keys(&found), expected, "{start:?} {end:?}");
            }
        }
    }
}

#[rstest::rstest]
#[tokio::test]
async fn a_page_takes_one_request_to_the_region_where_the_range_goes_on(
    #[values(Keyspace::Disable, IN_KEYSPACE)] keyspace: Keyspace,
) {
    let cluster = Arc::new(Cluster::new(keyspace, &["k05", "k08", "k15"]));
    let mut snapshot = snapshot(&cluster);
    // The range, the direction, the bounds of the request, the keys it finds
    // and what is left.
    for ((start, end), options, request, found, left) in [
        // As many as the limit: the scan goes on behind the last one.
        (
            ("k01", "k19"),
            FORWARD,
            ("k01", "k05"),
            vec!["k01", "k02", "k03"],
            some("k03\0", "k19"),
        ),
        (
            ("k01", "k19"),
            REVERSE,
            ("k15", "k19"),
            vec!["k18", "k17", "k16"],
            some("k01", "k16"),
        ),
        // Fewer: it goes on with the next region.
        (
            ("k06", "k19"),
            FORWARD,
            ("k06", "k08"),
            vec!["k06", "k07"],
            some("k08", "k19"),
        ),
        (
            ("k01", "k17"),
            REVERSE,
            ("k15", "k17"),
            vec!["k16", "k15"],
            some("k01", "k15"),
        ),
        // The range ends where a region does.
        (
            ("k06", "k08"),
            FORWARD,
            ("k06", "k08"),
            vec!["k06", "k07"],
            None,
        ),
        (
            ("k06", "k08"),
            REVERSE,
            ("k06", "k08"),
            vec!["k07", "k06"],
            None,
        ),
        // The last pair of the page is the last one of the range.
        (
            ("k05", "k07\0"),
            FORWARD,
            ("k05", "k07\0"),
            vec!["k05", "k06", "k07"],
            None,
        ),
        (
            ("k05", "k08"),
            REVERSE,
            ("k05", "k08"),
            vec!["k07", "k06", "k05"],
            None,
        ),
    ] {
        cluster.requests.lock().unwrap().clear();
        let page = snapshot.scan_page(range(start, end), options).await;
        let page = page.unwrap();
        let sent = vec![(request.0.to_owned(), request.1.to_owned(), 3)];
        assert_eq!(*cluster.requests.lock().unwrap(), sent, "{start} {end}");
        assert_eq!(keys(&page.pairs), found, "{start} {end}");
        assert_eq!(rest(&page), left, "{start} {end}");
    }
}

#[tokio::test]
async fn an_open_range_ends_with_the_keyspace_or_the_last_region() {
    let (from, all) = (BoundRange::from("k18".to_owned()..), BoundRange::from(..));
    for keyspace in [Keyspace::Disable, IN_KEYSPACE] {
        let cluster = Arc::new(Cluster::new(keyspace, &["k19"]));
        let found = all_pages(&cluster, from.clone(), FORWARD).await.unwrap();
        assert_eq!(keys(&found), ["k18", "k19"]);
        let found = all_pages(&cluster, all.clone(), FORWARD).await.unwrap();
        assert_eq!(found.len(), 20);
    }
    let cluster = Arc::new(Cluster::new(IN_KEYSPACE, &["k19"]));
    let found = all_pages(&cluster, from.clone(), REVERSE).await.unwrap();
    assert_eq!(keys(&found), ["k19", "k18"]);
    let found = all_pages(&cluster, all, REVERSE).await.unwrap();
    assert_eq!(found.len(), 20);
    // The empty key is the first one. An empty end key would mean no end.
    let mut cluster = Cluster::new(IN_KEYSPACE, &[]);
    let first = encoded("", IN_KEYSPACE).into();
    cluster.data.insert(first, b"first".to_vec());
    let cluster = Arc::new(cluster);
    for options in [FORWARD, REVERSE] {
        let found = all_pages(&cluster, BoundRange::from(..), options).await;
        assert_eq!(found.unwrap().len(), 21);
    }
    // PD can't be asked for the last region.
    let cluster = Arc::new(Cluster::new(Keyspace::Disable, &["k19"]));
    let found = all_pages(&cluster, from, REVERSE).await;
    assert!(matches!(found, Err(Error::StringError(message))
        if message == "a page in reverse needs a range with an end key"));
}

#[tokio::test]
async fn nothing_is_asked_for_an_empty_range_or_no_pairs() {
    let cluster = Arc::new(Cluster::new(IN_KEYSPACE, &["k10"]));
    let mut snapshot = snapshot(&cluster);
    for options in [FORWARD, REVERSE] {
        let none = ScanPageOptions {
            limit: 0,
            ..options
        };
        for (start, end, options, left) in [
            ("k05", "k05", options, None),
            ("k05", "k04", options, None),
            ("k05", "k05", none, None),
            ("k05", "k15", none, some("k05", "k15")),
        ] {
            let page = snapshot.scan_page(range(start, end), options).await;
            let page = page.unwrap();
            assert!(page.pairs.is_empty());
            assert_eq!(rest(&page), left);
        }
    }
    assert!(cluster.requests.lock().unwrap().is_empty());
}

fn epoch_not_match() -> kvrpcpb::ScanResponse {
    kvrpcpb::ScanResponse {
        region_error: Some(errorpb::Error {
            epoch_not_match: Some(Default::default()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[rstest::rstest]
#[case(FORWARD, ("k02", "k10"), vec!["k02", "k03", "k04"])]
#[case(REVERSE, ("k10", "k18"), vec!["k17", "k16", "k15"])]
#[tokio::test]
async fn a_region_that_splits_is_located_again_at_the_side_where_the_scan_goes_on(
    #[case] options: ScanPageOptions,
    #[case] child: (&str, &str),
    #[case] found: Vec<&str>,
) {
    let cluster = Cluster::new(IN_KEYSPACE, &[]);
    let cluster = cluster.interrupted(|request, _| (request == 1).then(|| Ok(epoch_not_match())));
    let cluster = Arc::new(cluster);
    let mut snapshot = snapshot(&cluster);
    // The region is located before it splits.
    let before = cluster.region(|_| true).unwrap();
    let located = Mutex::new(Some(before));
    let splitting = cluster.clone();
    let locate = move |belongs: &dyn Fn(&RegionWithLeader) -> bool| {
        let stale = located.lock().unwrap().take();
        if stale.is_some() {
            splitting.split("k10");
        }
        stale.map_or_else(|| splitting.region(belongs), Ok)
    };
    let pd = Arc::get_mut(&mut snapshot.rpc).unwrap();
    let mock = std::mem::replace(pd, MockPdClient::default());
    *pd = match options.reverse {
        true => mock.with_region_for_end_key_hook(move |key| {
            locate(&|region: &RegionWithLeader| region.contains_before(key))
        }),
        false => mock.with_region_for_key_hook(move |key| {
            locate(&|region: &RegionWithLeader| region.contains(key))
        }),
    };
    let page = snapshot.scan_page(range("k02", "k18"), options).await;
    assert_eq!(keys(&page.unwrap().pairs), found);
    let request = |(start, end): (&str, &str)| (start.to_owned(), end.to_owned(), 3);
    let sent = vec![request(("k02", "k18")), request(child)];
    assert_eq!(*cluster.requests.lock().unwrap(), sent);
}

#[rstest::rstest]
#[tokio::test]
async fn a_lock_is_resolved_before_the_page_is_read_again(
    #[values(FORWARD, REVERSE)] options: ScanPageOptions,
) {
    let locked = || {
        let key = Vec::from(encoded("k05", IN_KEYSPACE));
        let lock = kvrpcpb::LockInfo {
            key: key.clone(),
            primary_lock: key.clone(),
            lock_version: 1,
            lock_ttl: 1,
            ..Default::default()
        };
        let error = kvrpcpb::KeyError {
            locked: Some(lock),
            ..Default::default()
        };
        kvrpcpb::ScanResponse {
            pairs: vec![kvrpcpb::KvPair {
                key,
                error: Some(error),
                ..Default::default()
            }],
            ..Default::default()
        }
    };
    let cluster = Cluster::new(IN_KEYSPACE, &["k05", "k08"]);
    let cluster = Arc::new(cluster.interrupted(move |n, _| (n == 1).then(|| Ok(locked()))));
    let mut snapshot = snapshot(&cluster);
    let page = snapshot.scan_page(range("k05", "k08"), options).await;
    assert_eq!(page.unwrap().pairs.len(), 3);
    let request = ("k05".to_owned(), "k08".to_owned(), 3);
    let sent = vec![request.clone(), request];
    assert_eq!(*cluster.requests.lock().unwrap(), sent);
}

#[tokio::test]
async fn a_store_that_cannot_be_reached_is_asked_again_and_other_errors_end_the_page() {
    let unreachable = || Err(tonic::Status::unavailable("down").into());
    let cluster = Cluster::new(IN_KEYSPACE, &["k05"]);
    let cluster = Arc::new(cluster.interrupted(move |n, _| (n <= 2).then(unreachable)));
    let page = snapshot(&cluster)
        .scan_page(range("k01", "k08"), FORWARD)
        .await;
    assert_eq!(keys(&page.unwrap().pairs), ["k01", "k02", "k03"]);
    assert_eq!(cluster.requests.lock().unwrap().len(), 3);

    let broken = || Some(Err(Error::StringError("broken".to_owned())));
    let cluster = Cluster::new(IN_KEYSPACE, &["k05"]);
    let cluster = Arc::new(cluster.interrupted(move |_, _| broken()));
    let page = snapshot(&cluster)
        .scan_page(range("k01", "k08"), FORWARD)
        .await;
    assert!(matches!(page, Err(Error::StringError(message)) if message == "broken"));
    assert_eq!(cluster.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn an_error_that_no_store_can_heal_ends_the_page_after_one_request() {
    // The first is what tonic makes of a response that is too large.
    for code in [
        tonic::Code::OutOfRange,
        tonic::Code::ResourceExhausted,
        tonic::Code::InvalidArgument,
        tonic::Code::Unimplemented,
    ] {
        let failed = move |_, _| Some(Err(tonic::Status::new(code, "no").into()));
        let cluster = Cluster::new(IN_KEYSPACE, &[]).interrupted(failed);
        let cluster = Arc::new(cluster.with_voters([41, 42, 44]));
        for options in [FORWARD, REVERSE] {
            cluster.asked.lock().unwrap().clear();
            let page = snapshot(&cluster)
                .scan_page(range("k01", "k08"), options)
                .await;
            assert!(matches!(page, Err(Error::GrpcAPI(status)) if status.code() == code));
            assert_eq!(*cluster.asked.lock().unwrap(), [41], "{code:?}");
        }
    }
}

/// PD may take a store for the leader's that is down, or that has lost the leadership.
#[rstest::rstest]
#[tokio::test]
async fn the_other_voters_of_a_region_are_asked_if_the_leader_fails(
    #[values(FORWARD, REVERSE)] options: ScanPageOptions,
    #[values(tonic::Code::Unavailable, tonic::Code::DeadlineExceeded)] code: tonic::Code,
) {
    let not_leader = || kvrpcpb::ScanResponse {
        region_error: Some(errorpb::Error {
            not_leader: Some(Default::default()),
            ..Default::default()
        }),
        ..Default::default()
    };
    let cluster = Cluster::new(IN_KEYSPACE, &["k05", "k08"]);
    let cluster = cluster.interrupted(move |_, store| match store {
        41 => Some(Err(tonic::Status::new(code, "down").into())),
        42 => Some(Ok(not_leader())),
        _ => None,
    });
    let cluster = Arc::new(cluster.with_voters([41, 42, 44]));
    let mut snapshot = snapshot(&cluster);
    // The second page goes to the store that answered.
    for asked in [&[41, 42, 44][..], &[44]] {
        cluster.asked.lock().unwrap().clear();
        cluster.requests.lock().unwrap().clear();
        let page = snapshot.scan_page(range("k05", "k08"), options).await;
        assert_eq!(page.unwrap().pairs.len(), 3);
        assert_eq!(*cluster.asked.lock().unwrap(), asked);
        let request = ("k05".to_owned(), "k08".to_owned(), 3);
        assert_eq!(
            *cluster.requests.lock().unwrap(),
            vec![request; asked.len()]
        );
    }
}
