// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use std::iter;
use std::sync::atomic;
use std::sync::atomic::AtomicU8;
use std::sync::Arc;
use std::time::Instant;

use derive_new::new;
use fail::fail_point;
use futures::prelude::*;
use log::{debug, error, info, trace, warn};
use tokio::time::Duration;

use crate::backoff::Backoff;
use crate::backoff::DEFAULT_REGION_BACKOFF;
use crate::pd::PdClient;
use crate::pd::PdRpcClient;
use crate::proto::kvrpcpb;
use crate::proto::pdpb::Timestamp;
use crate::request::Collect;
use crate::request::CollectError;
use crate::request::CollectSingle;
use crate::request::CollectWithShard;
use crate::request::EncodeKeyspace;
use crate::request::KeyMode;
use crate::request::Keyspace;
use crate::request::Plan;
use crate::request::PlanBuilder;
use crate::request::RetryOptions;
use crate::request::TruncateKeyspace;
use crate::timestamp::TimestampExt;
use crate::transaction::buffer::Buffer;
use crate::transaction::lock::format_key_for_log;
use crate::transaction::lowering::*;
use crate::transaction::requests::background_context;
use crate::transaction::requests::new_coprocessor_request;
use crate::transaction::requests::CoprocessorOptions;
use crate::transaction::requests::CoprocessorResponse;
use crate::BoundRange;
use crate::Error;
use crate::Key;
use crate::KvPair;
use crate::Result;
use crate::Value;

mod scanner;
pub use scanner::ScanPage;
pub use scanner::ScanPageOptions;
pub use scanner::Scanner;

/// An undo-able set of actions on the dataset.
///
/// Create a transaction using a [`TransactionClient`](crate::TransactionClient), then run actions
/// (such as `get`, or `put`) on the transaction. Reads are executed immediately, writes are
/// buffered locally. Once complete, `commit` the transaction. Behind the scenes, the client will
/// perform a two phase commit and return success as soon as the writes are guaranteed to be
/// committed (some finalisation may continue in the background after the return, but no data can be
/// lost).
///
/// TiKV transactions use multi-version concurrency control. All reads logically happen at the start
/// of the transaction (at the start timestamp, `start_ts`). Once a transaction is commited, a
/// its writes atomically become visible to other transactions at (logically) the commit timestamp.
///
/// In other words, a transaction can read data that was committed at `commit_ts` < its `start_ts`,
/// and its writes are readable by transactions with `start_ts` >= its `commit_ts`.
///
/// Mutations are buffered locally and sent to the TiKV cluster at the time of commit.
/// In a pessimistic transaction, all write operations and `xxx_for_update` operations will immediately
/// acquire locks from TiKV. Such a lock blocks other transactions from writing to that key.
/// A lock exists until the transaction is committed or rolled back, or the lock reaches its time to
/// live (TTL).
///
/// For details, the [SIG-Transaction](https://github.com/tikv/sig-transaction)
/// provides materials explaining designs and implementations of TiKV transactions.
///
/// # Examples
///
/// ```rust,no_run
/// # use tikv_client::{Config, TransactionClient};
/// # use futures::prelude::*;
/// # futures::executor::block_on(async {
/// let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
/// let mut txn = client.begin_optimistic().await.unwrap();
/// let foo = txn.get("foo".to_owned()).await.unwrap().unwrap();
/// txn.put("bar".to_owned(), foo).await.unwrap();
/// txn.commit().await.unwrap();
/// # });
/// ```
pub struct Transaction<PdC: PdClient = PdRpcClient> {
    status: Arc<AtomicU8>,
    timestamp: Timestamp,
    buffer: Buffer,
    rpc: Arc<PdC>,
    options: TransactionOptions,
    keyspace: Keyspace,
    is_heartbeat_started: bool,
    /// Set once the transaction enters the commit path (`StartedCommit`), where
    /// prewrite may place 2PC locks. Kept as a dedicated flag because the status
    /// transitions to `StartedRollback` on rollback, losing the fact that commit
    /// had started — which a rollback retry would otherwise need to know.
    prewritten: bool,
    start_instant: Instant,
}

impl<PdC: PdClient> Transaction<PdC> {
    pub(crate) fn new(
        timestamp: Timestamp,
        rpc: Arc<PdC>,
        options: TransactionOptions,
        keyspace: Keyspace,
    ) -> Transaction<PdC> {
        let status = if options.read_only {
            TransactionStatus::ReadOnly
        } else {
            TransactionStatus::Active
        };
        Transaction {
            status: Arc::new(AtomicU8::new(status as u8)),
            timestamp,
            buffer: Buffer::new(options.is_pessimistic()),
            rpc,
            options,
            keyspace,
            is_heartbeat_started: false,
            prewritten: false,
            start_instant: std::time::Instant::now(),
        }
    }

    /// Create a new 'get' request
    ///
    /// Once resolved this request will result in the fetching of the value associated with the
    /// given key.
    ///
    /// Retuning `Ok(None)` indicates the key does not exist in TiKV.
    ///
    /// # Examples
    /// ```rust,no_run
    /// # use tikv_client::{Value, Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100", "192.168.0.101"]).await.unwrap();
    /// let mut txn = client.begin_optimistic().await.unwrap();
    /// let key = "TiKV".to_owned();
    /// let result: Option<Value> = txn.get(key).await.unwrap();
    /// # });
    /// ```
    pub async fn get(&mut self, key: impl Into<Key>) -> Result<Option<Value>> {
        trace!("invoking transactional get request");
        self.check_allow_operation().await?;
        let timestamp = self.timestamp.clone();
        let rpc = self.rpc.clone();
        let key = key.into().encode_keyspace(self.keyspace, KeyMode::Txn);
        let retry_options = self.options.retry_options.clone();
        let keyspace = self.keyspace;

        self.buffer
            .get_or_else(key, |key| async move {
                let request = new_get_request(key, timestamp.clone());
                let plan = PlanBuilder::new(rpc, keyspace, request)
                    .resolve_lock(timestamp, retry_options.lock_backoff, keyspace)
                    .retry_multi_region(DEFAULT_REGION_BACKOFF)
                    .merge(CollectSingle)
                    .post_process_default()
                    .plan();
                plan.execute().await
            })
            .await
    }

    /// Create a `get for update` request.
    ///
    /// The request reads and "locks" a key. It is similar to `SELECT ... FOR
    /// UPDATE` in TiDB, and has different behavior in optimistic and
    /// pessimistic transactions.
    ///
    /// # Optimistic transaction
    ///
    /// It reads at the "start timestamp" and caches the value, just like normal
    /// get requests. The lock is written in prewrite and commit, so it cannot
    /// prevent concurrent transactions from writing the same key, but can only
    /// prevent itself from committing.
    ///
    /// # Pessimistic transaction
    ///
    /// It reads at the "current timestamp" and thus does not cache the value.
    /// So following read requests won't be affected by the `get_for_udpate`.
    /// A lock will be acquired immediately with this request, which prevents
    /// concurrent transactions from mutating the keys.
    ///
    /// The "current timestamp" (also called `for_update_ts` of the request) is fetched from PD.
    ///
    /// Note: The behavior of this command under pessimistic transaction does not follow snapshot.
    /// It reads the latest value (using current timestamp), and the value is not cached in the
    /// local buffer. So normal `get`-like commands after `get_for_update` will not be influenced,
    /// they still read values at the transaction's `start_ts`.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Value, Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100", "192.168.0.101"]).await.unwrap();
    /// let mut txn = client.begin_pessimistic().await.unwrap();
    /// let key = "TiKV".to_owned();
    /// let result: Value = txn.get_for_update(key).await.unwrap().unwrap();
    /// // now the key "TiKV" is locked, other transactions cannot modify it
    /// // Finish the transaction...
    /// txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn get_for_update(&mut self, key: impl Into<Key>) -> Result<Option<Value>> {
        debug!("invoking transactional get_for_update request");
        self.check_allow_operation().await?;
        if !self.is_pessimistic() {
            let key = key.into();
            self.lock_keys(iter::once(key.clone())).await?;
            self.get(key).await
        } else {
            let key = key.into().encode_keyspace(self.keyspace, KeyMode::Txn);
            let mut pairs = self.pessimistic_lock(iter::once(key), true).await?;
            debug_assert!(pairs.len() <= 1);
            match pairs.pop() {
                Some(pair) => Ok(Some(pair.1)),
                None => Ok(None),
            }
        }
    }

    /// Check whether a key exists.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Value, Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100", "192.168.0.101"]).await.unwrap();
    /// let mut txn = client.begin_pessimistic().await.unwrap();
    /// let exists = txn.key_exists("k1".to_owned()).await.unwrap();
    /// txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn key_exists(&mut self, key: impl Into<Key>) -> Result<bool> {
        debug!("invoking transactional key_exists request");
        Ok(self.get(key).await?.is_some())
    }

    /// Create a new 'batch get' request.
    ///
    /// Once resolved this request will result in the fetching of the values associated with the
    /// given keys.
    ///
    /// Non-existent entries will not appear in the result. The order of the keys is not retained in
    /// the result.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Key, Value, Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # use std::collections::HashMap;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100", "192.168.0.101"]).await.unwrap();
    /// let mut txn = client.begin_optimistic().await.unwrap();
    /// let keys = vec!["TiKV".to_owned(), "TiDB".to_owned()];
    /// let result: HashMap<Key, Value> = txn
    ///     .batch_get(keys)
    ///     .await
    ///     .unwrap()
    ///     .map(|pair| (pair.0, pair.1))
    ///     .collect();
    /// // Finish the transaction...
    /// txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn batch_get(
        &mut self,
        keys: impl IntoIterator<Item = impl Into<Key>>,
    ) -> Result<impl Iterator<Item = KvPair>> {
        debug!("invoking transactional batch_get request");
        self.check_allow_operation().await?;
        let timestamp = self.timestamp.clone();
        let rpc = self.rpc.clone();
        let keyspace = self.keyspace;
        let keys = keys
            .into_iter()
            .map(move |k| k.into().encode_keyspace(keyspace, KeyMode::Txn));
        let retry_options = self.options.retry_options.clone();

        self.buffer
            .batch_get_or_else(keys, move |keys| async move {
                let request = new_batch_get_request(keys, timestamp.clone());
                let plan = PlanBuilder::new(rpc, keyspace, request)
                    .resolve_lock(timestamp, retry_options.lock_backoff, keyspace)
                    .retry_multi_region(retry_options.region_backoff)
                    .merge(Collect)
                    .plan();
                plan.execute().await.map(|r| r.into_iter().collect())
            })
            .await
            .map(move |pairs| pairs.map(move |pair| pair.truncate_keyspace(keyspace)))
    }

    /// Create a new 'batch get for update' request.
    ///
    /// Similar to [`get_for_update`](Transaction::get_for_update), but it works
    /// for a batch of keys.
    ///
    /// Non-existent entries will not appear in the result. The order of the
    /// keys is not retained in the result.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Key, Value, Config, TransactionClient, KvPair};
    /// # use futures::prelude::*;
    /// # use std::collections::HashMap;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100", "192.168.0.101"]).await.unwrap();
    /// let mut txn = client.begin_pessimistic().await.unwrap();
    /// let keys = vec!["foo".to_owned(), "bar".to_owned()];
    /// let result: Vec<KvPair> = txn
    ///     .batch_get_for_update(keys)
    ///     .await
    ///     .unwrap();
    /// // now "foo" and "bar" are both locked
    /// // Finish the transaction...
    /// txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn batch_get_for_update(
        &mut self,
        keys: impl IntoIterator<Item = impl Into<Key>>,
    ) -> Result<Vec<KvPair>> {
        debug!("invoking transactional batch_get_for_update request");
        self.check_allow_operation().await?;
        if !self.is_pessimistic() {
            let keys: Vec<Key> = keys.into_iter().map(|k| k.into()).collect();
            self.lock_keys(keys.clone()).await?;
            Ok(self.batch_get(keys).await?.collect())
        } else {
            let keyspace = self.keyspace;
            let keys = keys
                .into_iter()
                .map(move |k| k.into().encode_keyspace(keyspace, KeyMode::Txn));
            let pairs = self
                .pessimistic_lock(keys, true)
                .await?
                .truncate_keyspace(keyspace);
            Ok(pairs)
        }
    }

    /// Create a `get for share` request: like [`get_for_update`](Transaction::get_for_update),
    /// but locks the key in **shared** mode.
    ///
    /// Several transactions can hold a shared lock on the same key at once; a transaction that
    /// wants to lock the key exclusively or write it waits until they finish. This is what a
    /// foreign key check needs: the referenced row must not be deleted or have its key changed
    /// while the referencing row is written, but other transactions referencing the same row
    /// need not wait for each other.
    ///
    /// Shared locks need a TiKV version that supports them (tikv/tikv#19087) and are only
    /// available in pessimistic transactions. Restrictions, as in client-go:
    ///
    /// - A shared lock cannot be the primary lock of a transaction, so the transaction must
    ///   first lock a key exclusively or write one; otherwise this returns
    ///   [`Error::SharedLockWithoutPrimary`].
    /// - A key locked in shared mode cannot later be locked exclusively or written by the same
    ///   transaction ([`Error::SharedLockUpgrade`]).
    /// - A transaction holding shared locks commits with plain 2PC: async commit and 1PC are
    ///   turned off for it.
    ///
    /// A key the transaction already holds exclusively (locked or written) stays exclusive.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Value, Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100", "192.168.0.101"]).await.unwrap();
    /// let mut txn = client.begin_pessimistic().await.unwrap();
    /// txn.put("child".to_owned(), "parent-1".to_owned()).await.unwrap();
    /// // The parent row now cannot be deleted until this transaction ends, but other
    /// // transactions may lock it in shared mode too.
    /// let parent: Option<Value> = txn.get_for_share("parent-1".to_owned()).await.unwrap();
    /// txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn get_for_share(&mut self, key: impl Into<Key>) -> Result<Option<Value>> {
        debug!("invoking transactional get_for_share request");
        let mut pairs = self.batch_get_for_share(iter::once(key.into())).await?;
        debug_assert!(pairs.len() <= 1);
        Ok(pairs.pop().map(|pair| pair.1))
    }

    /// Create a `batch_get for share` request: like
    /// [`batch_get_for_update`](Transaction::batch_get_for_update), but locks the keys in
    /// **shared** mode. See [`get_for_share`](Transaction::get_for_share) for the semantics and
    /// restrictions of shared locks.
    ///
    /// Only pessimistic transactions support shared locks; others return
    /// [`Error::InvalidTransactionType`].
    pub async fn batch_get_for_share(
        &mut self,
        keys: impl IntoIterator<Item = impl Into<Key>>,
    ) -> Result<Vec<KvPair>> {
        debug!("invoking transactional batch_get_for_share request");
        self.check_allow_operation().await?;
        if !self.is_pessimistic() {
            return Err(Error::InvalidTransactionType);
        }
        let keyspace = self.keyspace;
        let keys = keys
            .into_iter()
            .map(move |k| k.into().encode_keyspace(keyspace, KeyMode::Txn));
        let pairs = self
            .pessimistic_lock_shared(keys, true)
            .await?
            .truncate_keyspace(keyspace);
        Ok(pairs)
    }

    /// Lock the given keys in **shared** mode without reading them. See
    /// [`get_for_share`](Transaction::get_for_share) for the semantics and restrictions of
    /// shared locks.
    ///
    /// Only pessimistic transactions support shared locks; others return
    /// [`Error::InvalidTransactionType`].
    pub async fn lock_keys_shared(
        &mut self,
        keys: impl IntoIterator<Item = impl Into<Key>>,
    ) -> Result<()> {
        debug!("invoking transactional lock_keys_shared request");
        self.check_allow_operation().await?;
        if !self.is_pessimistic() {
            return Err(Error::InvalidTransactionType);
        }
        let keyspace = self.keyspace;
        let keys = keys
            .into_iter()
            .map(move |k| k.into().encode_keyspace(keyspace, KeyMode::Txn));
        self.pessimistic_lock_shared(keys, false).await?;
        Ok(())
    }

    /// Create a new 'scan' request.
    ///
    /// Once resolved this request will result in a `Vec` of all key-value pairs that lie in the
    /// specified range.
    ///
    /// If the number of eligible key-value pairs are greater than `limit`,
    /// only the first `limit` pairs are returned, ordered by key.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Key, KvPair, Value, Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # use std::collections::HashMap;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100", "192.168.0.101"]).await.unwrap();
    /// let mut txn = client.begin_optimistic().await.unwrap();
    /// let key1: Key = b"foo".to_vec().into();
    /// let key2: Key = b"bar".to_vec().into();
    /// let result: Vec<KvPair> = txn
    ///     .scan(key1..key2, 10)
    ///     .await
    ///     .unwrap()
    ///     .collect();
    /// // Finish the transaction...
    /// txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn scan(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<impl Iterator<Item = KvPair>> {
        debug!("invoking transactional scan request");
        self.scan_inner(range, limit, false, false).await
    }

    /// Send a coprocessor request of type `tp` over `ranges`, read at this
    /// transaction's start timestamp.
    ///
    /// The request is split along Region boundaries and each Region runs it
    /// over its part of a range. Responses come back in the order of the
    /// ranges and, in each of them, in key order, one per Region;
    /// [`CoprocessorResponse::start`] and [`CoprocessorResponse::end`] say
    /// which part one is about. Locks met by a Region are resolved and that
    /// Region is retried.
    ///
    /// The request sees only committed data: writes buffered in this
    /// transaction are not visible to it. A caller that has buffered writes
    /// in `ranges` must not use it.
    ///
    /// [`CoprocessorOptions`] bound the work:
    ///
    /// - `paging_size`, when not zero, asks each Region to stop after that
    ///   many keys; a Region that stops early sets
    ///   [`CoprocessorResponse::resume_key`] to the first key it did not
    ///   process.
    /// - `max_regions`, when not zero, sends the request only to the first
    ///   `max_regions` Regions of the ranges (by the Region cache), where each
    ///   range counts for itself. If there are more, the last response's
    ///   `resume_key` is where they start (unless that Region already stopped
    ///   earlier), so callers that need only a few results, such as a limit,
    ///   can continue Region batch by Region batch instead of contacting every
    ///   Region at once.
    /// - `concurrency`, when not zero, is the most Regions running the request
    ///   at once (default 16), so one large request cannot occupy every TiKV
    ///   at the same time.
    /// - `background` lets other requests go first, and leaves TiKV's block
    ///   cache as it is.
    pub async fn coprocessor(
        &mut self,
        tp: i64,
        data: Vec<u8>,
        ranges: impl IntoIterator<Item = impl Into<BoundRange>>,
        options: CoprocessorOptions,
    ) -> Result<Vec<CoprocessorResponse>> {
        let CoprocessorOptions {
            paging_size,
            max_regions,
            concurrency,
            background,
        } = options;
        debug!("invoking transactional coprocessor request");
        self.check_allow_operation().await?;
        let timestamp = self.timestamp.clone();
        let keyspace = self.keyspace;
        // The ranges up to the end of the first `max_regions` Regions, and
        // where the next Region starts if there is one.
        let mut covered = Vec::new();
        let mut clipped = None;
        let mut regions = 0;
        'ranges: for range in ranges {
            let range = range.into().encode_keyspace(keyspace, KeyMode::Txn);
            let (start, end) = range.into_keys();
            let end = end.unwrap_or_default();
            // The next Region of the range to count, if they are limited.
            let mut next = (max_regions > 0).then(|| start.clone());
            while let Some(at) = next.take() {
                if regions == max_regions {
                    if at != start {
                        covered.push((start.into(), at.clone().into()));
                    }
                    clipped = Some(at);
                    break 'ranges;
                }
                regions += 1;
                let region_end = self.rpc.region_for_key(&at).await?.end_key();
                let goes_on = !region_end.is_empty() && (end.is_empty() || region_end < end);
                next = goes_on.then_some(region_end);
            }
            covered.push((start.into(), end.into()));
        }
        let mut request =
            new_coprocessor_request(tp, data, covered, timestamp.version(), paging_size);
        request.context = background.then(background_context);
        let plan = PlanBuilder::new(self.rpc.clone(), keyspace, request)
            .resolve_lock(
                timestamp,
                self.options.retry_options.lock_backoff.clone(),
                keyspace,
            )
            .preserve_shard()
            .retry_multi_region(self.options.retry_options.region_backoff.clone())
            .concurrency(concurrency)
            .merge(CollectWithShard)
            .plan();
        let mut responses = plan.execute().await?;
        if let Some(resume) = clipped {
            match responses.last_mut() {
                Some(last) if last.resume_key.is_none() => last.resume_key = Some(resume),
                Some(_) => {}
                None => responses.push(CoprocessorResponse {
                    data: Vec::new(),
                    start: resume.clone(),
                    end: resume.clone(),
                    resume_key: Some(resume),
                }),
            }
        }
        Ok(responses
            .into_iter()
            .map(|resp| CoprocessorResponse {
                data: resp.data,
                start: resp.start.truncate_keyspace(keyspace),
                end: resp.end.truncate_keyspace(keyspace),
                resume_key: resp.resume_key.map(|k| k.truncate_keyspace(keyspace)),
            })
            .collect())
    }

    /// Create a new 'scan' request that only returns the keys.
    ///
    /// Once resolved this request will result in a `Vec` of keys that lies in the specified range.
    ///
    /// If the number of eligible keys are greater than `limit`,
    /// only the first `limit` keys are returned, ordered by key.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Key, KvPair, Value, Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # use std::collections::HashMap;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100", "192.168.0.101"]).await.unwrap();
    /// let mut txn = client.begin_optimistic().await.unwrap();
    /// let key1: Key = b"foo".to_vec().into();
    /// let key2: Key = b"bar".to_vec().into();
    /// let result: Vec<Key> = txn
    ///     .scan_keys(key1..key2, 10)
    ///     .await
    ///     .unwrap()
    ///     .collect();
    /// // Finish the transaction...
    /// txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn scan_keys(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<impl Iterator<Item = Key>> {
        debug!("invoking transactional scan_keys request");
        Ok(self
            .scan_inner(range, limit, true, false)
            .await?
            .map(KvPair::into_key))
    }

    /// Create a 'scan_reverse' request.
    ///
    /// Similar to [`scan`](Transaction::scan), but scans in the reverse direction.
    pub async fn scan_reverse(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<impl Iterator<Item = KvPair>> {
        debug!("invoking transactional scan_reverse request");
        self.scan_inner(range, limit, false, true).await
    }

    /// Create a 'scan_keys_reverse' request.
    ///
    /// Similar to [`scan`](Transaction::scan_keys), but scans in the reverse direction.
    pub async fn scan_keys_reverse(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
    ) -> Result<impl Iterator<Item = Key>> {
        debug!("invoking transactional scan_keys_reverse request");
        Ok(self
            .scan_inner(range, limit, true, true)
            .await?
            .map(KvPair::into_key))
    }

    /// Sets the value associated with the given key.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Key, Value, Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100", "192.168.0.101"]).await.unwrap();
    /// let mut txn = client.begin_optimistic().await.unwrap();
    /// let key = "foo".to_owned();
    /// let val = "FOO".to_owned();
    /// txn.put(key, val);
    /// txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn put(&mut self, key: impl Into<Key>, value: impl Into<Value>) -> Result<()> {
        trace!("invoking transactional put request");
        self.check_allow_operation().await?;
        let key = key.into().encode_keyspace(self.keyspace, KeyMode::Txn);
        if self.is_pessimistic() {
            self.pessimistic_lock(iter::once(key.clone()), false)
                .await?;
        }
        self.buffer.put(key, value.into());
        Ok(())
    }

    /// Inserts the value associated with the given key.
    ///
    /// Similar to [`put'], but it has an additional constraint that the key should not exist
    /// before this operation.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Key, Value, Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100", "192.168.0.101"]).await.unwrap();
    /// let mut txn = client.begin_optimistic().await.unwrap();
    /// let key = "foo".to_owned();
    /// let val = "FOO".to_owned();
    /// txn.insert(key, val);
    /// txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn insert(&mut self, key: impl Into<Key>, value: impl Into<Value>) -> Result<()> {
        debug!("invoking transactional insert request");
        self.check_allow_operation().await?;
        let key = key.into().encode_keyspace(self.keyspace, KeyMode::Txn);
        if self.buffer.is_locked_shared(&key) {
            return Err(Error::SharedLockUpgrade);
        }
        if self.buffer.get(&key).is_some() {
            return Err(Error::DuplicateKeyInsertion);
        }
        if self.is_pessimistic() {
            if !self.buffer.is_locked_exclusive(&key) {
                self.pessimistic_lock(
                    iter::once((key.clone(), kvrpcpb::Assertion::NotExist)),
                    false,
                )
                .await?;
            } else if !self.buffer.is_deleted(&key)
                && !self.read_held(vec![key.clone()]).await?.is_empty()
            {
                // Prewrite doesn't check that the key is absent if the transaction
                // holds its lock.
                return Err(Error::DuplicateKeyInsertion);
            }
        }
        self.buffer.insert(key, value.into());
        Ok(())
    }

    /// Deletes the given key and its value from the database.
    ///
    /// Deleting a non-existent key will not result in an error.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Key, Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100", "192.168.0.101"]).await.unwrap();
    /// let mut txn = client.begin_optimistic().await.unwrap();
    /// let key = "foo".to_owned();
    /// txn.delete(key);
    /// txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn delete(&mut self, key: impl Into<Key>) -> Result<()> {
        debug!("invoking transactional delete request");
        self.check_allow_operation().await?;
        let key = key.into().encode_keyspace(self.keyspace, KeyMode::Txn);
        if self.is_pessimistic() {
            self.pessimistic_lock(iter::once(key.clone()), false)
                .await?;
        }
        self.buffer.delete(key);
        Ok(())
    }

    /// Batch mutate the database.
    ///
    /// Only `Put` and `Delete` are supported.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Key, Config, TransactionClient, transaction::Mutation};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100", "192.168.0.101"]).await.unwrap();
    /// let mut txn = client.begin_optimistic().await.unwrap();
    /// let mutations = vec![
    ///     Mutation::Delete("k0".to_owned().into()),
    ///     Mutation::Put("k1".to_owned().into(), b"v1".to_vec()),
    /// ];
    /// txn.batch_mutate(mutations).await.unwrap();
    /// txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn batch_mutate(
        &mut self,
        mutations: impl IntoIterator<Item = Mutation>,
    ) -> Result<()> {
        debug!("invoking transactional batch mutate request");
        self.check_allow_operation().await?;
        let mutations: Vec<Mutation> = mutations
            .into_iter()
            .map(|mutation| mutation.encode_keyspace(self.keyspace, KeyMode::Txn))
            .collect();
        if self.is_pessimistic() {
            self.pessimistic_lock(mutations.iter().map(|m| m.key().clone()), false)
                .await?;
            for m in mutations {
                self.buffer.mutate(m);
            }
        } else {
            for m in mutations.into_iter() {
                self.buffer.mutate(m);
            }
        }
        Ok(())
    }

    /// Lock the given keys without mutating their values.
    ///
    /// In optimistic mode, write conflicts are not checked until commit.
    /// So use this command to indicate that
    /// "I do not want to commit if the value associated with this key has been modified".
    /// It's useful to avoid the *write skew* anomaly.
    ///
    /// In pessimistic mode, it is similar to [`batch_get_for_update`](Transaction::batch_get_for_update),
    /// except that it does not read values.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let mut txn = client.begin_optimistic().await.unwrap();
    /// txn.lock_keys(vec!["TiKV".to_owned(), "Rust".to_owned()]);
    /// // ... Do some actions.
    /// txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn lock_keys(
        &mut self,
        keys: impl IntoIterator<Item = impl Into<Key>>,
    ) -> Result<()> {
        debug!("invoking transactional lock_keys request");
        self.check_allow_operation().await?;
        let keyspace = self.keyspace;
        let keys = keys
            .into_iter()
            .map(move |k| k.into().encode_keyspace(keyspace, KeyMode::Txn));
        match self.options.kind {
            TransactionKind::Optimistic => {
                for key in keys {
                    self.buffer.lock(key);
                }
            }
            TransactionKind::Pessimistic(_) => {
                self.pessimistic_lock(keys, false).await?;
            }
        }
        Ok(())
    }

    /// Lock the given keys like [`lock_keys`](Transaction::lock_keys) does in pessimistic mode, but
    /// only as they were at `for_update_ts`: if one of them was written after that, this fails
    /// with a write conflict and locks none of them. The other lock calls take a fresh timestamp
    /// and lock the newest version, whatever it is.
    ///
    /// With the start timestamp, that is the check that an optimistic transaction makes when it
    /// commits. It is for keys that the transaction writes without having locked them when it
    /// read them. Keys that the transaction holds already are left as they are.
    ///
    /// Only pessimistic transactions support this; others return
    /// [`Error::InvalidTransactionType`].
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, TransactionClient};
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let mut txn = client.begin_pessimistic().await.unwrap();
    /// let key = "TiKV".to_owned();
    /// let value = txn.get(key.clone()).await.unwrap().unwrap_or_default();
    /// txn.lock_keys_at(vec![key.clone()], txn.start_timestamp()).await.unwrap();
    /// // Nobody has written the key since it was read.
    /// txn.put(key, [value, b"!".to_vec()].concat()).await.unwrap();
    /// txn.commit().await.unwrap();
    /// # });
    /// ```
    pub async fn lock_keys_at(
        &mut self,
        keys: impl IntoIterator<Item = impl Into<Key>>,
        for_update_ts: Timestamp,
    ) -> Result<()> {
        debug!("invoking transactional lock_keys_at request");
        self.check_allow_operation().await?;
        if !self.is_pessimistic() {
            return Err(Error::InvalidTransactionType);
        }
        let keyspace = self.keyspace;
        let keys: Vec<Key> = keys
            .into_iter()
            .map(move |k| k.into().encode_keyspace(keyspace, KeyMode::Txn))
            .collect();
        if keys.iter().any(|k| self.buffer.is_locked_shared(k)) {
            return Err(Error::SharedLockUpgrade);
        }
        let new: Vec<Key> = keys
            .into_iter()
            .filter(|k| !self.buffer.is_locked_exclusive(k))
            .collect();
        self.pessimistic_lock_in_mode(new, false, false, Some(for_update_ts))
            .await?;
        Ok(())
    }

    /// Commits the actions of the transaction. On success, we return the commit timestamp (or
    /// `None` if there was nothing to commit).
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, Timestamp, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let mut txn = client.begin_optimistic().await.unwrap();
    /// // ... Do some actions.
    /// let result: Timestamp = txn.commit().await.unwrap().unwrap();
    /// # });
    /// ```
    pub async fn commit(&mut self) -> Result<Option<Timestamp>> {
        debug!(
            "committing transaction, start_ts: {}",
            self.timestamp.version()
        );
        if !self.transit_status(
            |status| {
                matches!(
                    status,
                    TransactionStatus::StartedCommit | TransactionStatus::Active
                )
            },
            TransactionStatus::StartedCommit,
        ) {
            return Err(Error::OperationAfterCommitError);
        }
        // Record that the commit path has been entered; prewrite may place 2PC
        // locks. A later rollback needs this even after the status has moved on
        // to `StartedRollback` (see `rollback`).
        self.prewritten = true;

        let primary_key = self.buffer.get_primary_key();
        let mutations = self.buffer.to_proto_mutations();
        if mutations.is_empty() {
            assert!(primary_key.is_none());
            return Ok(None);
        }

        let mut options = self.options.clone();
        if self.buffer.has_shared_locks() {
            // As in client-go: the primary lock must be an exclusive one, and a transaction
            // holding shared locks commits with plain 2PC.
            let primary_is_exclusive = primary_key.as_ref().is_some_and(|primary| {
                mutations.iter().any(|m| {
                    m.key == <Vec<u8>>::from(primary.clone())
                        && m.op != kvrpcpb::Op::SharedLock as i32
                })
            });
            if !primary_is_exclusive {
                return Err(Error::SharedLockWithoutPrimary);
            }
            options.async_commit = false;
            options.try_one_pc = false;
        }

        self.start_auto_heartbeat().await;

        let res = Committer::new(
            primary_key,
            mutations,
            self.timestamp.clone(),
            self.rpc.clone(),
            options,
            self.keyspace,
            self.buffer.get_write_size() as u64,
            self.start_instant,
        )
        .commit()
        .await;

        if let Ok(commit_ts) = &res {
            self.set_status(TransactionStatus::Committed);
            debug!(
                "transaction committed, start_ts: {}, commit_ts: {:?}, elapsed: {:?}",
                self.timestamp.version(),
                commit_ts.as_ref().map(|ts| ts.version()),
                self.start_instant.elapsed(),
            );
        }
        res
    }

    /// Rollback the transaction.
    ///
    /// If it succeeds, all mutations made by this transaction will be discarded.
    ///
    /// # Examples
    ///
    /// ```rust,no_run
    /// # use tikv_client::{Config, Timestamp, TransactionClient};
    /// # use futures::prelude::*;
    /// # futures::executor::block_on(async {
    /// # let client = TransactionClient::new(vec!["192.168.0.100"]).await.unwrap();
    /// let mut txn = client.begin_optimistic().await.unwrap();
    /// // ... Do some actions.
    /// txn.rollback().await.unwrap();
    /// # });
    /// ```
    pub async fn rollback(&mut self) -> Result<()> {
        debug!(
            "rolling back transaction, start_ts: {}",
            self.timestamp.version()
        );
        // A transaction that already started committing may have placed prewrite
        // (2PC) locks; use the persisted flag so the committer rolls those back
        // with `BatchRollback` rather than `PessimisticRollback` (which cannot
        // clear them). Reading it from the status would be wrong on a rollback
        // retry: the status is already `StartedRollback` by then, so the fact
        // that commit had started would be lost.
        let prewritten = self.prewritten;
        if !self.transit_status(
            |status| {
                matches!(
                    status,
                    TransactionStatus::StartedRollback
                        | TransactionStatus::Active
                        | TransactionStatus::StartedCommit
                )
            },
            TransactionStatus::StartedRollback,
        ) {
            return Err(Error::OperationAfterCommitError);
        }

        let primary_key = self.buffer.get_primary_key();
        let mutations = self.buffer.to_proto_mutations();
        let res = Committer::new(
            primary_key,
            mutations,
            self.timestamp.clone(),
            self.rpc.clone(),
            self.options.clone(),
            self.keyspace,
            self.buffer.get_write_size() as u64,
            self.start_instant,
        )
        .rollback(prewritten)
        .await;

        if res.is_ok() {
            self.set_status(TransactionStatus::Rolledback);
            debug!(
                "transaction rolled back, start_ts: {}",
                self.timestamp.version()
            );
        }
        res
    }

    /// Get the start timestamp of this transaction.
    pub fn start_timestamp(&self) -> Timestamp {
        self.timestamp.clone()
    }

    /// Send a heart beat message to keep the transaction alive on the server and update its TTL.
    ///
    /// Returns the TTL set on the transaction's locks by TiKV.
    #[doc(hidden)]
    pub async fn send_heart_beat(&mut self) -> Result<u64> {
        debug!("sending heartbeat, start_ts: {}", self.timestamp.version());
        self.check_allow_operation().await?;
        let primary_key = match self.buffer.get_primary_key() {
            Some(k) => k,
            None => return Err(Error::NoPrimaryKey),
        };
        let request = new_heart_beat_request(
            self.timestamp.clone(),
            primary_key,
            self.start_instant.elapsed().as_millis() as u64 + MAX_TTL,
        );
        let plan = PlanBuilder::new(self.rpc.clone(), self.keyspace, request)
            .resolve_lock(
                self.timestamp.clone(),
                self.options.retry_options.lock_backoff.clone(),
                self.keyspace,
            )
            .retry_multi_region(self.options.retry_options.region_backoff.clone())
            .extract_error()
            .merge(CollectSingle)
            .post_process_default()
            .plan();
        plan.execute().await
    }

    async fn scan_inner(
        &mut self,
        range: impl Into<BoundRange>,
        limit: u32,
        key_only: bool,
        reverse: bool,
    ) -> Result<impl Iterator<Item = KvPair>> {
        self.check_allow_operation().await?;
        let timestamp = self.timestamp.clone();
        let rpc = self.rpc.clone();
        let retry_options = self.options.retry_options.clone();
        let keyspace = self.keyspace;
        let range = range.into().encode_keyspace(self.keyspace, KeyMode::Txn);

        self.buffer
            .scan_and_fetch(
                range,
                limit,
                !key_only,
                reverse,
                move |new_range, new_limit| async move {
                    let request = new_scan_request(
                        new_range,
                        timestamp.clone(),
                        new_limit,
                        key_only,
                        reverse,
                    );
                    let plan = PlanBuilder::new(rpc, keyspace, request)
                        .resolve_lock(timestamp, retry_options.lock_backoff, keyspace)
                        .retry_multi_region(retry_options.region_backoff)
                        .merge(Collect)
                        .plan();
                    plan.execute().await.map(|r| r.into_iter().collect())
                },
            )
            .await
            .map(move |pairs| pairs.map(move |pair| pair.truncate_keyspace(keyspace)))
    }

    /// Pessimistically lock the keys, and optionally retrieve corresponding values.
    /// If a key does not exist, the corresponding pair will not appear in the result.
    ///
    /// Once resolved it acquires locks on the keys in TiKV.
    /// A lock prevents other transactions from mutating the entry until it is released.
    ///
    /// Keys that the transaction holds already are not locked again. A lock can get lost: once
    /// its TTL has passed without a heartbeat, because this process was paused for example,
    /// another transaction may resolve it and commit a write to the key. TiKV would grant the
    /// lock a second time, and the commit would then overwrite that write. Without a second
    /// request TiKV finds the lock missing in prewrite, and the commit fails.
    ///
    /// # Panics
    ///
    /// Only valid for pessimistic transactions, panics if called on an optimistic transaction.
    async fn pessimistic_lock(
        &mut self,
        keys: impl IntoIterator<Item = impl PessimisticLock>,
        need_value: bool,
    ) -> Result<Vec<KvPair>> {
        let keys: Vec<_> = keys.into_iter().collect();
        if keys
            .iter()
            .any(|k| self.buffer.is_locked_shared(&k.clone().key()))
        {
            return Err(Error::SharedLockUpgrade);
        }
        let (held, new): (Vec<_>, Vec<_>) = keys
            .into_iter()
            .partition(|k| self.buffer.is_locked_exclusive(&k.clone().key()));
        let mut pairs = self
            .pessimistic_lock_in_mode(new, need_value, false, None)
            .await?;
        if need_value {
            let held = held.into_iter().map(|k| k.key()).collect();
            pairs.extend(self.read_held(held).await?);
        }
        Ok(pairs)
    }

    /// Pessimistically locks `keys` in shared mode. Keys that the transaction holds already, in
    /// either mode, are not locked again (see `pessimistic_lock`), so that the ones that it holds
    /// exclusively stay exclusive.
    async fn pessimistic_lock_shared(
        &mut self,
        keys: impl IntoIterator<Item = Key>,
        need_value: bool,
    ) -> Result<Vec<KvPair>> {
        let keys: Vec<Key> = keys.into_iter().collect();
        if keys.is_empty() {
            return Ok(vec![]);
        }
        let has_exclusive_primary = self
            .buffer
            .get_primary_key()
            .is_some_and(|primary| self.buffer.is_locked_exclusive(&primary));
        if !has_exclusive_primary {
            return Err(Error::SharedLockWithoutPrimary);
        }
        let (held, new): (Vec<Key>, Vec<Key>) = keys
            .into_iter()
            .partition(|k| self.buffer.is_locked_exclusive(k) || self.buffer.is_locked_shared(k));
        let mut pairs = self
            .pessimistic_lock_in_mode(new, need_value, true, None)
            .await?;
        if need_value {
            pairs.extend(self.read_held(held).await?);
        }
        Ok(pairs)
    }

    /// Reads the latest committed values of keys that this transaction holds, in either mode.
    /// No other transaction can commit a write to them while the locks are held, and reads
    /// ignore pessimistic locks, so a read at a fresh timestamp returns what locking them
    /// returned. If a lock got lost, the value can be a newer one, and the commit fails.
    async fn read_held(&mut self, keys: Vec<Key>) -> Result<Vec<KvPair>> {
        if keys.is_empty() {
            return Ok(vec![]);
        }
        let read_ts = self.rpc.clone().get_timestamp().await?;
        let request = new_batch_get_request(keys.into_iter(), read_ts.clone());
        let plan = PlanBuilder::new(self.rpc.clone(), self.keyspace, request)
            .resolve_lock(
                read_ts,
                self.options.retry_options.lock_backoff.clone(),
                self.keyspace,
            )
            .retry_multi_region(self.options.retry_options.region_backoff.clone())
            .merge(Collect)
            .plan();
        plan.execute().await
    }

    /// Requests the locks of `keys`, at a fresh timestamp unless there is a `for_update_ts`.
    async fn pessimistic_lock_in_mode(
        &mut self,
        keys: Vec<impl PessimisticLock>,
        need_value: bool,
        shared: bool,
        for_update_ts: Option<Timestamp>,
    ) -> Result<Vec<KvPair>> {
        assert!(
            matches!(self.options.kind, TransactionKind::Pessimistic(_)),
            "`pessimistic_lock` is only valid to use with pessimistic transactions"
        );

        if keys.is_empty() {
            return Ok(vec![]);
        }
        debug!(
            "acquiring pessimistic lock, start_ts: {}, keys: {}, need_value: {}, shared: {}",
            self.timestamp.version(),
            keys.len(),
            need_value,
            shared,
        );

        let first_key = keys[0].clone().key();
        // we do not set the primary key here, because pessimistic lock request
        // can fail, in which case the keys may not be part of the transaction.
        let primary_lock = self
            .buffer
            .get_primary_key()
            .unwrap_or_else(|| first_key.clone());
        let for_update_ts = match for_update_ts {
            Some(ts) => ts,
            None => self.rpc.clone().get_timestamp().await?,
        };
        self.options.push_for_update_ts(for_update_ts.clone());
        let new_request = if shared {
            new_shared_pessimistic_lock_request
        } else {
            new_pessimistic_lock_request
        };
        let request = new_request(
            keys.clone().into_iter(),
            primary_lock,
            self.timestamp.clone(),
            MAX_TTL,
            for_update_ts.clone(),
            need_value,
        );
        let plan = PlanBuilder::new(self.rpc.clone(), self.keyspace, request)
            .resolve_lock(
                self.timestamp.clone(),
                self.options.retry_options.lock_backoff.clone(),
                self.keyspace,
            )
            .preserve_shard()
            .retry_multi_region_preserve_results(self.options.retry_options.region_backoff.clone())
            .merge(CollectWithShard)
            .plan();
        let pairs = plan.execute().await;

        if let Err(err) = pairs {
            match err {
                Error::PessimisticLockError {
                    inner,
                    success_keys,
                } if !success_keys.is_empty() => {
                    debug!(
                        "pessimistic lock failed, rolling back {} partially-acquired lock(s), start_ts: {}, for_update_ts: {}",
                        success_keys.len(),
                        self.timestamp.version(),
                        for_update_ts.version(),
                    );
                    let keys = success_keys.into_iter().map(Key::from);
                    self.pessimistic_lock_rollback(keys, self.timestamp.clone(), for_update_ts)
                        .await?;
                    Err(*inner)
                }
                _ => Err(err),
            }
        } else {
            if shared {
                // A shared lock is never the primary lock; the caller checked that
                // the transaction has a primary key already.
                for key in keys {
                    self.buffer.lock_shared(key.key());
                }
            } else {
                // primary key will be set here if needed
                self.buffer.primary_key_or(&first_key);
                for key in keys {
                    self.buffer.lock(key.key());
                }
            }

            self.start_auto_heartbeat().await;

            pairs
        }
    }

    /// Rollback pessimistic lock
    async fn pessimistic_lock_rollback(
        &mut self,
        keys: impl Iterator<Item = Key>,
        start_version: Timestamp,
        for_update_ts: Timestamp,
    ) -> Result<()> {
        let keys: Vec<_> = keys.into_iter().collect();
        if keys.is_empty() {
            return Ok(());
        }
        debug!(
            "rolling back pessimistic lock, start_ts: {}, for_update_ts: {}, keys: {}",
            start_version.version(),
            for_update_ts.version(),
            keys.len(),
        );

        let req = new_pessimistic_rollback_request(
            keys.clone().into_iter(),
            start_version.clone(),
            for_update_ts,
        );
        let plan = PlanBuilder::new(self.rpc.clone(), self.keyspace, req)
            .resolve_lock(
                start_version,
                self.options.retry_options.lock_backoff.clone(),
                self.keyspace,
            )
            .retry_multi_region(self.options.retry_options.region_backoff.clone())
            .extract_error()
            .plan();
        plan.execute().await?;

        for key in keys {
            self.buffer.unlock(&key);
        }
        Ok(())
    }

    /// Checks if the transaction can perform arbitrary operations.
    async fn check_allow_operation(&self) -> Result<()> {
        match self.get_status() {
            TransactionStatus::ReadOnly | TransactionStatus::Active => Ok(()),
            TransactionStatus::Committed
            | TransactionStatus::Rolledback
            | TransactionStatus::StartedCommit
            | TransactionStatus::StartedRollback
            | TransactionStatus::Dropped => Err(Error::OperationAfterCommitError),
        }
    }

    fn is_pessimistic(&self) -> bool {
        matches!(self.options.kind, TransactionKind::Pessimistic(_))
    }

    async fn start_auto_heartbeat(&mut self) {
        if !self.options.heartbeat_option.is_auto_heartbeat() || self.is_heartbeat_started {
            return;
        }
        self.is_heartbeat_started = true;

        let status = self.status.clone();
        let primary_key = self
            .buffer
            .get_primary_key()
            .expect("Primary key should exist");
        let start_ts = self.timestamp.clone();
        let region_backoff = self.options.retry_options.region_backoff.clone();
        let rpc = self.rpc.clone();
        let heartbeat_interval = match self.options.heartbeat_option {
            HeartbeatOption::NoHeartbeat => DEFAULT_HEARTBEAT_INTERVAL,
            HeartbeatOption::FixedTime(heartbeat_interval) => heartbeat_interval,
        };
        let start_instant = self.start_instant;
        let keyspace = self.keyspace;
        debug!(
            "starting auto-heartbeat, start_ts: {}, interval: {:?}",
            self.timestamp.version(),
            heartbeat_interval,
        );

        let heartbeat_task = async move {
            loop {
                tokio::time::sleep(heartbeat_interval).await;
                {
                    let status: TransactionStatus = status.load(atomic::Ordering::Acquire).into();
                    if matches!(
                        status,
                        TransactionStatus::Rolledback
                            | TransactionStatus::Committed
                            | TransactionStatus::Dropped
                    ) {
                        break;
                    }
                }
                let request = new_heart_beat_request(
                    start_ts.clone(),
                    primary_key.clone(),
                    start_instant.elapsed().as_millis() as u64 + MAX_TTL,
                );
                let plan = PlanBuilder::new(rpc.clone(), keyspace, request)
                    .retry_multi_region(region_backoff.clone())
                    .merge(CollectSingle)
                    .plan();
                plan.execute().await?;
            }
            Ok::<(), Error>(())
        };

        let start_ts_for_log = self.timestamp.version();
        tokio::spawn(async move {
            if let Err(err) = heartbeat_task.await {
                log::error!(
                    "auto-heartbeat task terminated, start_ts: {}: {}",
                    start_ts_for_log,
                    err
                );
            }
        });
    }

    fn get_status(&self) -> TransactionStatus {
        self.status.load(atomic::Ordering::Acquire).into()
    }

    fn set_status(&self, status: TransactionStatus) {
        self.status.store(status as u8, atomic::Ordering::Release);
    }

    fn transit_status<F>(&self, check_status: F, next: TransactionStatus) -> bool
    where
        F: Fn(TransactionStatus) -> bool,
    {
        let mut current = self.get_status();
        while check_status(current) {
            if current == next {
                return true;
            }
            match self.status.compare_exchange_weak(
                current as u8,
                next as u8,
                atomic::Ordering::AcqRel,
                atomic::Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(x) => current = x.into(),
            }
        }
        false
    }
}

impl<PdC: PdClient> Drop for Transaction<PdC> {
    fn drop(&mut self) {
        debug!(
            "dropping transaction, start_ts: {}, status: {:?}",
            self.timestamp.version(),
            self.get_status()
        );
        if std::thread::panicking() {
            return;
        }
        if self.get_status() == TransactionStatus::Active {
            let start_ts = self.timestamp.version();
            match self.options.check_level {
                CheckLevel::Panic => {
                    panic!("dropping an active transaction (start_ts: {start_ts}). Consider commit or rollback it.")
                }
                CheckLevel::Warn => {
                    warn!("dropping an active transaction, start_ts: {start_ts}. Consider commit or rollback it.")
                }
                // Even with the drop check disabled, leave a debug breadcrumb so
                // an unfinished transaction is not completely silent.
                CheckLevel::None => {
                    debug!("dropping an active transaction (drop check disabled), start_ts: {start_ts}")
                }
            }
        }
        self.set_status(TransactionStatus::Dropped);
    }
}

/// The default max TTL of a lock in milliseconds. Also called `ManagedLockTTL` in TiDB.
const MAX_TTL: u64 = 20000;
/// The default TTL of a lock in milliseconds.
const DEFAULT_LOCK_TTL: u64 = 3000;
/// The default heartbeat interval
const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_millis(MAX_TTL / 2);
/// TiKV recommends each RPC packet should be less than around 1MB. We keep KV size of
/// each request below 16KB.
pub const TXN_COMMIT_BATCH_SIZE: u64 = 16 * 1024;
const TTL_FACTOR: f64 = 6000.0;

/// Optimistic or pessimistic transaction.
#[derive(Clone, PartialEq, Debug)]
pub enum TransactionKind {
    Optimistic,
    /// Argument is the transaction's for_update_ts
    Pessimistic(Timestamp),
}

/// Options for configuring a transaction.
///
/// `TransactionOptions` has a builder-style API.
#[derive(Clone, PartialEq, Debug)]
pub struct TransactionOptions {
    /// Optimistic or pessimistic (default) transaction.
    kind: TransactionKind,
    /// Try using 1pc rather than 2pc (default is to always use 2pc).
    try_one_pc: bool,
    /// Try to use async commit (default is not to).
    async_commit: bool,
    /// Is the transaction read only? (Default is no).
    read_only: bool,
    /// How to retry in the event of certain errors.
    retry_options: RetryOptions,
    /// What to do if the transaction is dropped without an attempt to commit or rollback
    check_level: CheckLevel,
    #[doc(hidden)]
    heartbeat_option: HeartbeatOption,
}

#[derive(Clone, PartialEq, Eq, Debug)]
pub enum HeartbeatOption {
    NoHeartbeat,
    FixedTime(Duration),
}

impl Default for TransactionOptions {
    fn default() -> TransactionOptions {
        Self::new_pessimistic()
    }
}

impl TransactionOptions {
    /// Default options for an optimistic transaction.
    pub fn new_optimistic() -> TransactionOptions {
        TransactionOptions {
            kind: TransactionKind::Optimistic,
            try_one_pc: false,
            async_commit: false,
            read_only: false,
            retry_options: RetryOptions::default_optimistic(),
            check_level: CheckLevel::Panic,
            heartbeat_option: HeartbeatOption::FixedTime(DEFAULT_HEARTBEAT_INTERVAL),
        }
    }

    /// Default options for a pessimistic transaction.
    pub fn new_pessimistic() -> TransactionOptions {
        TransactionOptions {
            kind: TransactionKind::Pessimistic(Timestamp::from_version(0)),
            try_one_pc: false,
            async_commit: false,
            read_only: false,
            retry_options: RetryOptions::default_pessimistic(),
            check_level: CheckLevel::Panic,
            heartbeat_option: HeartbeatOption::FixedTime(DEFAULT_HEARTBEAT_INTERVAL),
        }
    }

    /// Try to use async commit.
    #[must_use]
    pub fn use_async_commit(mut self) -> TransactionOptions {
        self.async_commit = true;
        self
    }

    /// Try to use 1pc.
    #[must_use]
    pub fn try_one_pc(mut self) -> TransactionOptions {
        self.try_one_pc = true;
        self
    }

    /// Make the transaction read only.
    #[must_use]
    pub fn read_only(mut self) -> TransactionOptions {
        self.read_only = true;
        self
    }

    /// Don't automatically resolve locks and retry if keys are locked.
    #[must_use]
    pub fn no_resolve_locks(mut self) -> TransactionOptions {
        self.retry_options.lock_backoff = Backoff::no_backoff();
        self
    }

    /// Don't automatically resolve regions with PD if we have outdated region information.
    #[must_use]
    pub fn no_resolve_regions(mut self) -> TransactionOptions {
        self.retry_options.region_backoff = Backoff::no_backoff();
        self
    }

    /// Set RetryOptions.
    #[must_use]
    pub fn retry_options(mut self, options: RetryOptions) -> TransactionOptions {
        self.retry_options = options;
        self
    }

    /// Set the behavior when dropping a transaction without an attempt to commit or rollback it.
    #[must_use]
    pub fn drop_check(mut self, level: CheckLevel) -> TransactionOptions {
        self.check_level = level;
        self
    }

    fn push_for_update_ts(&mut self, for_update_ts: Timestamp) {
        match &mut self.kind {
            TransactionKind::Optimistic => unreachable!(),
            TransactionKind::Pessimistic(old_for_update_ts) => {
                self.kind = TransactionKind::Pessimistic(Timestamp::from_version(std::cmp::max(
                    old_for_update_ts.version(),
                    for_update_ts.version(),
                )));
            }
        }
    }

    #[must_use]
    pub fn heartbeat_option(mut self, heartbeat_option: HeartbeatOption) -> TransactionOptions {
        self.heartbeat_option = heartbeat_option;
        self
    }

    // Returns true if these options describe a pessimistic transaction.
    pub fn is_pessimistic(&self) -> bool {
        match self.kind {
            TransactionKind::Pessimistic(_) => true,
            TransactionKind::Optimistic => false,
        }
    }
}

/// Determines what happens when a transaction is dropped without being rolled back or committed.
///
/// The default is to panic.
#[derive(Clone, Eq, PartialEq, Debug)]
pub enum CheckLevel {
    /// The program will panic.
    ///
    /// Note that if the thread is already panicking, then we will not double-panic and abort, but
    /// just ignore the issue.
    Panic,
    /// Log a warning.
    Warn,
    /// Do nothing
    None,
}

impl HeartbeatOption {
    pub fn is_auto_heartbeat(&self) -> bool {
        !matches!(self, HeartbeatOption::NoHeartbeat)
    }
}

#[derive(Clone, Eq, PartialEq, Debug)]
pub enum Mutation {
    Put(Key, Value),
    Delete(Key),
}

impl Mutation {
    pub fn key(&self) -> &Key {
        match self {
            Mutation::Put(key, _) => key,
            Mutation::Delete(key) => key,
        }
    }
}

/// A struct wrapping the details of two-phase commit protocol (2PC).
///
/// The two phases are `prewrite` and `commit`.
/// Generally, the `prewrite` phase is to send data to all regions and write them.
/// The `commit` phase is to mark all written data as successfully committed.
///
/// The committer implements `prewrite`, `commit` and `rollback` functions.
#[allow(clippy::too_many_arguments)]
#[derive(new)]
struct Committer<PdC: PdClient = PdRpcClient> {
    primary_key: Option<Key>,
    mutations: Vec<kvrpcpb::Mutation>,
    start_version: Timestamp,
    rpc: Arc<PdC>,
    options: TransactionOptions,
    keyspace: Keyspace,
    #[new(default)]
    undetermined: bool,
    write_size: u64,
    start_instant: Instant,
}

impl<PdC: PdClient> Committer<PdC> {
    async fn commit(mut self) -> Result<Option<Timestamp>> {
        debug!(
            "committing (2pc), start_ts: {}",
            self.start_version.version()
        );

        let min_commit_ts = match self.prewrite().await {
            Ok(ts) => ts,
            Err(e) => {
                // With async commit or 1PC the PREWRITE is the commit point: when the
                // server reports the outcome as unknown (errorpb.UndeterminedResult),
                // or we never received its answer at all (a gRPC error), the
                // transaction may already be durable, and a plain error would invite
                // the caller to replay it. client-go marks undetermined the same way
                // (prewrite.go, prewrite1BatchReqHandler.drop: any RPC error on an
                // async-commit/1PC prewrite sets the committer's undetermined error).
                //
                // PRECISION NOTE: if 1PC was configured but sharding disabled it on
                // the actual requests (multi-region transactions), this is
                // conservative — it can report UNDETERMINED for a prewrite that could
                // not have committed. That is the safe direction: the caller verifies
                // instead of replaying. The per-request 1PC state is not observable
                // on the error path; precise gating belongs to the upfront
                // single-region 1PC decision (client-go's checkOnePC shape) that full
                // 1PC support will introduce.
                return if (self.options.async_commit || self.options.try_one_pc)
                    && is_commit_outcome_unknown(&e)
                {
                    Err(Error::UndeterminedError(Box::new(e)))
                } else {
                    Err(e)
                };
            }
        };

        fail_point!("after-prewrite", |_| {
            Err(Error::StringError(
                "failpoint: after-prewrite return error".to_owned(),
            ))
        });

        // If we didn't use 1pc, prewrite will set `try_one_pc` to false.
        if self.options.try_one_pc {
            return Ok(min_commit_ts);
        }

        let commit_ts = if self.options.async_commit {
            // FIXME: min_commit_ts == 0 => fallback to normal 2PC
            min_commit_ts.unwrap()
        } else {
            match self.commit_primary_with_retry().await {
                Ok(commit_ts) => commit_ts,
                Err(e) => {
                    return if self.undetermined {
                        Err(Error::UndeterminedError(Box::new(e)))
                    } else {
                        Err(e)
                    };
                }
            }
        };
        tokio::spawn(self.commit_secondary(commit_ts.clone()).map(|res| {
            if let Err(e) = res {
                log::warn!("Failed to commit secondary keys: {}", e);
            }
        }));
        Ok(Some(commit_ts))
    }

    async fn prewrite(&mut self) -> Result<Option<Timestamp>> {
        debug!(
            "prewriting, start_ts: {}, mutations: {}",
            self.start_version.version(),
            self.mutations.len()
        );
        let primary_lock = self.primary_key.clone().unwrap();
        let elapsed = self.start_instant.elapsed().as_millis() as u64;
        let lock_ttl = self.calc_txn_lock_ttl();
        let mut request = match &self.options.kind {
            TransactionKind::Optimistic => new_prewrite_request(
                self.mutations.clone(),
                primary_lock,
                self.start_version.clone(),
                lock_ttl + elapsed,
            ),
            TransactionKind::Pessimistic(for_update_ts) => new_pessimistic_prewrite_request(
                self.mutations.clone(),
                primary_lock,
                self.start_version.clone(),
                lock_ttl + elapsed,
                for_update_ts.clone(),
            ),
        };

        request.use_async_commit = self.options.async_commit;
        request.try_one_pc = self.options.try_one_pc;
        request.secondaries = self
            .mutations
            .iter()
            .filter(|m| self.primary_key.as_ref().unwrap() != m.key.as_ref())
            .map(|m| m.key.clone())
            .collect();
        // FIXME set max_commit_ts and min_commit_ts

        let builder = PlanBuilder::new(self.rpc.clone(), self.keyspace, request).resolve_lock(
            self.start_version.clone(),
            self.options.retry_options.lock_backoff.clone(),
            self.keyspace,
        );
        // With async commit or 1PC this prewrite IS the commit point, so an unknown
        // apply outcome must not be retried away or overwritten by a later error
        // (stricter than client-go, in the safe direction; commit() classifies it).
        // An ordinary 2PC prewrite retries, as client-go's does.
        let builder = if self.options.async_commit || self.options.try_one_pc {
            builder.retry_multi_region_terminal_on_undetermined(
                self.options.retry_options.region_backoff.clone(),
            )
        } else {
            builder.retry_multi_region(self.options.retry_options.region_backoff.clone())
        };
        let plan = builder.merge(CollectError).extract_error().plan();
        let response = plan.execute().await?;

        if self.options.try_one_pc && response.len() == 1 {
            if response[0].one_pc_commit_ts == 0 {
                return Err(Error::OnePcFailure);
            }

            return Ok(Timestamp::try_from_version(response[0].one_pc_commit_ts));
        }

        self.options.try_one_pc = false;

        let min_commit_ts = response
            .iter()
            .map(|r| {
                assert_eq!(r.one_pc_commit_ts, 0);
                r.min_commit_ts
            })
            .max()
            .map(Timestamp::from_version);

        Ok(min_commit_ts)
    }

    /// Commits the primary key and returns the commit version
    async fn commit_primary(&mut self) -> Result<Timestamp> {
        debug!(
            "committing primary, start_ts: {}",
            self.start_version.version()
        );
        let primary_key = self.primary_key.clone().into_iter();
        let commit_version = self.rpc.clone().get_timestamp().await?;
        let req = new_commit_request(
            primary_key,
            self.start_version.clone(),
            commit_version.clone(),
        );
        let plan = PlanBuilder::new(self.rpc.clone(), self.keyspace, req)
            .resolve_lock(
                self.start_version.clone(),
                self.options.retry_options.lock_backoff.clone(),
                self.keyspace,
            )
            // The primary commit is THE commit point: client-go returns
            // ErrResultUndetermined here rather than retrying (commit.go), so an
            // unknown outcome can never be overwritten by a later retry error.
            .retry_multi_region_terminal_on_undetermined(
                self.options.retry_options.region_backoff.clone(),
            )
            .extract_error()
            .plan();
        plan.execute()
            .inspect_err(|e| {
                debug!(
                    "commit primary error: {:?}, start_ts: {}",
                    e,
                    self.start_version.version()
                );
                // We don't know whether the transaction is committed or not if we fail to receive
                // the response — or if the server itself reports the raft outcome as unknown
                // (errorpb.UndeterminedResult). Then, we mark the transaction as undetermined
                // and propagate the error to the user. Failing-to-receive means ANY gRPC error:
                // dispatch failures are `Error::GrpcAPI` since the tonic migration (the old
                // `Error::Grpc`-only match here was a grpcio-era leftover that no longer caught
                // them), and client-go's equivalent (sender.GetRPCError(), commit.go) likewise
                // covers status errors and connection failures alike.
                //
                // PROVENANCE NOTE: this plan wraps the commit in `resolve_lock`, so an
                // undetermined error could in principle originate from an auxiliary
                // CheckTxnStatus/ResolveLock RPC rather than the commit dispatch itself. That
                // only over-reports (marks undetermined when the commit was actually rejected),
                // which is the SAFE direction — the caller verifies instead of assuming a clean
                // outcome. Distinguishing per-layer error provenance is a precision improvement,
                // not a safety fix, and is left as follow-up.
                if is_commit_outcome_unknown(e) {
                    self.undetermined = true;
                }
            })
            .await?;

        Ok(commit_version)
    }

    async fn commit_primary_with_retry(&mut self) -> Result<Timestamp> {
        loop {
            match self.commit_primary().await {
                Ok(commit_version) => return Ok(commit_version),
                Err(Error::MultipleKeyErrors(mut errors)) => match errors.pop() {
                    Some(Error::KeyError(key_err)) => {
                        if let Some(expired) = key_err.commit_ts_expired {
                            // Ref: https://github.com/tikv/client-go/blob/tidb-8.5/txnkv/transaction/commit.go
                            info!("2PC commit_ts rejected by TiKV, retry with a newer commit_ts, start_ts: {}",
                                self.start_version.version());

                            let primary_key = self.primary_key.as_ref().unwrap();
                            if primary_key != expired.key.as_ref() {
                                error!("2PC commit_ts rejected by TiKV, but the key is not the primary key, start_ts: {}, key: {}, primary: {}",
                                    self.start_version.version(), format_key_for_log(&expired.key), format_key_for_log(primary_key));
                                return Err(Error::StringError("2PC commitTS rejected by TiKV, but the key is not the primary key".to_string()));
                            }

                            // Do not retry for a txn which has a too large min_commit_ts.
                            // 3600000 << 18 = 943718400000
                            if expired
                                .min_commit_ts
                                .saturating_sub(expired.attempted_commit_ts)
                                > 943718400000
                            {
                                let msg = format!("2PC min_commit_ts is too large, we got min_commit_ts: {}, and attempted_commit_ts: {}",
                                                     expired.min_commit_ts, expired.attempted_commit_ts);
                                return Err(Error::StringError(msg));
                            }
                            continue;
                        } else {
                            return Err(Error::KeyError(key_err));
                        }
                    }
                    Some(err) => return Err(err),
                    None => unreachable!(),
                },
                Err(err) => return Err(err),
            }
        }
    }

    async fn commit_secondary(self, commit_version: Timestamp) -> Result<()> {
        debug!(
            "committing secondary keys, start_ts: {}, mutations: {}",
            self.start_version.version(),
            self.mutations.len()
        );
        let start_version = self.start_version.clone();
        let mutations_len = self.mutations.len();
        let primary_only = mutations_len == 1;
        #[cfg(not(feature = "integration-tests"))]
        let mutations = self.mutations.into_iter();

        #[cfg(feature = "integration-tests")]
        let mutations = self.mutations.into_iter().take({
            // Truncate mutation to a new length as `percent/100`.
            // Return error when truncate to zero.
            let fp = || -> Result<usize> {
                #[allow(unused_mut)]
                let mut new_len = mutations_len;
                fail_point!("before-commit-secondary", |percent| {
                    let percent = percent.unwrap().parse::<usize>().unwrap();
                    new_len = mutations_len * percent / 100;
                    if new_len == 0 {
                        Err(Error::StringError(
                            "failpoint: before-commit-secondary return error".to_owned(),
                        ))
                    } else {
                        debug!(
                            "failpoint: before-commit-secondary truncate mutation {} -> {}",
                            mutations_len, new_len
                        );
                        Ok(new_len)
                    }
                });
                Ok(new_len)
            };
            fp()?
        });

        let req = if self.options.async_commit {
            let keys = mutations.map(|m| m.key.into());
            new_commit_request(keys, start_version.clone(), commit_version)
        } else if primary_only {
            return Ok(());
        } else {
            let primary_key = self.primary_key.unwrap();
            let keys = mutations
                .map(|m| m.key.into())
                .filter(|key| &primary_key != key);
            new_commit_request(keys, start_version.clone(), commit_version)
        };
        let plan = PlanBuilder::new(self.rpc, self.keyspace, req)
            .resolve_lock(
                start_version,
                self.options.retry_options.lock_backoff,
                self.keyspace,
            )
            .retry_multi_region(self.options.retry_options.region_backoff)
            .extract_error()
            .plan();
        plan.execute().await?;
        Ok(())
    }

    /// Roll back the transaction.
    ///
    /// `prewritten` must be `true` when the transaction has already started
    /// committing (its prewrite may have placed 2PC locks). A pessimistic
    /// transaction that has been prewritten holds `Put`/`Delete` (2PC) locks,
    /// which `PessimisticRollback` cannot remove — it only clears
    /// `LockType::Pessimistic` locks and would silently leave the prewrite locks
    /// behind. Those are rolled back with `BatchRollback` (as the optimistic
    /// path and client-go's commit cleanup do), which rolls back by `start_ts`
    /// regardless of lock type. Only a pessimistic transaction that has *not*
    /// been prewritten (locks still pessimistic) uses the narrower
    /// `PessimisticRollback`.
    async fn rollback(self, prewritten: bool) -> Result<()> {
        debug!(
            "rolling back (2pc), start_ts: {}, prewritten: {}",
            self.start_version.version(),
            prewritten
        );
        fail_point!("before-rollback", |_| {
            Err(Error::StringError(
                "failpoint: before-rollback return error".to_owned(),
            ))
        });
        if self.options.kind == TransactionKind::Optimistic && self.mutations.is_empty() {
            return Ok(());
        }
        let keys = self
            .mutations
            .into_iter()
            .map(|mutation| mutation.key.into());
        let start_version = self.start_version.clone();
        let lock_backoff = self.options.retry_options.lock_backoff.clone();
        let region_backoff = self.options.retry_options.region_backoff.clone();
        let rpc = self.rpc;
        let keyspace = self.keyspace;
        match self.options.kind {
            TransactionKind::Pessimistic(for_update_ts) if !prewritten => {
                let req =
                    new_pessimistic_rollback_request(keys, start_version.clone(), for_update_ts);
                let plan = PlanBuilder::new(rpc, keyspace, req)
                    .resolve_lock(start_version, lock_backoff, keyspace)
                    .retry_multi_region(region_backoff)
                    .extract_error()
                    .plan();
                plan.execute().await?;
            }
            // Optimistic, or pessimistic after prewrite: BatchRollback clears
            // both pessimistic and 2PC locks by start_ts.
            _ => {
                let req = new_batch_rollback_request(keys, start_version.clone());
                let plan = PlanBuilder::new(rpc, keyspace, req)
                    .resolve_lock(start_version, lock_backoff, keyspace)
                    .retry_multi_region(region_backoff)
                    .extract_error()
                    .plan();
                plan.execute().await?;
            }
        }
        Ok(())
    }

    fn calc_txn_lock_ttl(&mut self) -> u64 {
        let mut lock_ttl = DEFAULT_LOCK_TTL;
        if self.write_size > TXN_COMMIT_BATCH_SIZE {
            let size_mb = self.write_size as f64 / 1024.0 / 1024.0;
            lock_ttl = (TTL_FACTOR * size_mb.sqrt()) as u64;
            lock_ttl = lock_ttl.clamp(DEFAULT_LOCK_TTL, MAX_TTL);
        }
        lock_ttl
    }
}

/// Is the outcome of a commit-point request unknown?
///
/// Two ways to lose certainty: we failed to receive a response (a gRPC error — the
/// analogue of client-go's `sender.GetRPCError()`, which records *any* error from the
/// RPC call: status errors and connection failures alike), or we received one and the
/// server itself reported the raft apply outcome unknown
/// (`errorpb.UndeterminedResult`). Note `Error::GrpcAPI` is the variant every KV RPC
/// dispatch failure takes since the tonic migration; `Error::Grpc` is only connection
/// establishment.
fn is_commit_outcome_unknown(e: &Error) -> bool {
    crate::request::plan::is_grpc_error(e) || crate::request::plan::is_undetermined_region_error(e)
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
#[repr(u8)]
enum TransactionStatus {
    /// The transaction is read-only [`Snapshot`](super::Snapshot), no need to commit or rollback or panic on drop.
    ReadOnly = 0,
    /// The transaction have not been committed or rolled back.
    Active = 1,
    /// The transaction has committed.
    Committed = 2,
    /// The transaction has tried to commit. Only `commit` is allowed.
    StartedCommit = 3,
    /// The transaction has rolled back.
    Rolledback = 4,
    /// The transaction has tried to rollback. Only `rollback` is allowed.
    StartedRollback = 5,
    /// The transaction has been dropped.
    Dropped = 6,
}

impl From<u8> for TransactionStatus {
    fn from(num: u8) -> Self {
        match num {
            0 => TransactionStatus::ReadOnly,
            1 => TransactionStatus::Active,
            2 => TransactionStatus::Committed,
            3 => TransactionStatus::StartedCommit,
            4 => TransactionStatus::Rolledback,
            5 => TransactionStatus::StartedRollback,
            6 => TransactionStatus::Dropped,
            _ => panic!("Unknown transaction status {}", num),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::io;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::Once;
    use std::time::Duration;

    use fail::FailScenario;

    use crate::mock::MockKvClient;
    use crate::mock::MockPdClient;
    use crate::proto::kvrpcpb;
    use crate::proto::kvrpcpb::prewrite_request::PessimisticAction;
    use crate::proto::pdpb::Timestamp;
    use crate::request::Keyspace;
    use crate::transaction::HeartbeatOption;
    use crate::transaction::Mutation;
    use crate::TimestampExt;
    use crate::Transaction;
    use crate::TransactionOptions;

    #[rstest::rstest]
    #[case(Keyspace::Disable)]
    #[case(Keyspace::Enable { keyspace_id: 0 })]
    #[tokio::test]
    async fn test_optimistic_heartbeat(#[case] keyspace: Keyspace) -> Result<(), io::Error> {
        let scenario = FailScenario::setup();
        fail::cfg("after-prewrite", "sleep(1500)").unwrap();
        let heartbeats = Arc::new(AtomicUsize::new(0));
        let heartbeats_cloned = heartbeats.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.downcast_ref::<kvrpcpb::TxnHeartBeatRequest>().is_some() {
                    heartbeats_cloned.fetch_add(1, Ordering::SeqCst);
                    Ok(Box::<kvrpcpb::TxnHeartBeatResponse>::default() as Box<dyn Any>)
                } else if req.downcast_ref::<kvrpcpb::PrewriteRequest>().is_some() {
                    Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>)
                } else {
                    Ok(Box::<kvrpcpb::CommitResponse>::default() as Box<dyn Any>)
                }
            },
        )));
        let key1 = "key1".to_owned();
        let mut heartbeat_txn = Transaction::new(
            Timestamp::default(),
            pd_client,
            TransactionOptions::new_optimistic()
                .heartbeat_option(HeartbeatOption::FixedTime(Duration::from_secs(1))),
            keyspace,
        );
        heartbeat_txn.put(key1.clone(), "foo").await.unwrap();
        let heartbeat_txn_handle = tokio::task::spawn_blocking(move || {
            assert!(futures::executor::block_on(heartbeat_txn.commit()).is_ok())
        });
        assert_eq!(heartbeats.load(Ordering::SeqCst), 0);
        heartbeat_txn_handle.await.unwrap();
        assert_eq!(heartbeats.load(Ordering::SeqCst), 1);
        scenario.teardown();
        Ok(())
    }

    #[rstest::rstest]
    #[case(Keyspace::Disable)]
    #[case(Keyspace::Enable { keyspace_id: 0 })]
    #[tokio::test]
    async fn test_pessimistic_heartbeat(#[case] keyspace: Keyspace) -> Result<(), io::Error> {
        let heartbeats = Arc::new(AtomicUsize::new(0));
        let heartbeats_cloned = heartbeats.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req.downcast_ref::<kvrpcpb::TxnHeartBeatRequest>().is_some() {
                    heartbeats_cloned.fetch_add(1, Ordering::SeqCst);
                    Ok(Box::<kvrpcpb::TxnHeartBeatResponse>::default() as Box<dyn Any>)
                } else if req.downcast_ref::<kvrpcpb::PrewriteRequest>().is_some() {
                    Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>)
                } else if req
                    .downcast_ref::<kvrpcpb::PessimisticLockRequest>()
                    .is_some()
                {
                    Ok(Box::<kvrpcpb::PessimisticLockResponse>::default() as Box<dyn Any>)
                } else {
                    Ok(Box::<kvrpcpb::CommitResponse>::default() as Box<dyn Any>)
                }
            },
        )));
        let key1 = "key1".to_owned();
        let mut heartbeat_txn = Transaction::new(
            Timestamp::default(),
            pd_client,
            TransactionOptions::new_pessimistic()
                .heartbeat_option(HeartbeatOption::FixedTime(Duration::from_secs(1))),
            keyspace,
        );
        heartbeat_txn.put(key1.clone(), "foo").await.unwrap();
        assert_eq!(heartbeats.load(Ordering::SeqCst), 0);
        tokio::time::sleep(tokio::time::Duration::from_millis(1500)).await;
        assert_eq!(heartbeats.load(Ordering::SeqCst), 1);
        let heartbeat_txn_handle = tokio::spawn(async move {
            assert!(heartbeat_txn.commit().await.is_ok());
        });
        heartbeat_txn_handle.await.unwrap();
        Ok(())
    }

    // A minimal capturing logger (no extra dependency) used to assert that
    // transaction lifecycle logs carry the txn's `start_ts`.
    static CAPTURED_LOGS: Mutex<Vec<String>> = Mutex::new(Vec::new());
    static LOGGER: CaptureLogger = CaptureLogger;
    static LOGGER_INIT: Once = Once::new();

    struct CaptureLogger;

    impl log::Log for CaptureLogger {
        fn enabled(&self, _metadata: &log::Metadata) -> bool {
            true
        }

        fn log(&self, record: &log::Record) {
            if let Ok(mut logs) = CAPTURED_LOGS.lock() {
                logs.push(record.args().to_string());
            }
        }

        fn flush(&self) {}
    }

    fn install_capture_logger() {
        LOGGER_INIT.call_once(|| {
            // Ignore the error if another logger is already installed in this
            // process; the assertion below only checks for presence of a unique
            // marker, so foreign records are harmless.
            let _ = log::set_logger(&LOGGER);
            log::set_max_level(log::LevelFilter::Debug);
        });
    }

    #[tokio::test]
    async fn commit_logs_start_ts() {
        install_capture_logger();
        CAPTURED_LOGS.lock().unwrap().clear();

        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            |req: &dyn Any| {
                if req.downcast_ref::<kvrpcpb::PrewriteRequest>().is_some() {
                    Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>)
                } else {
                    Ok(Box::<kvrpcpb::CommitResponse>::default() as Box<dyn Any>)
                }
            },
        )));

        // A unique start_ts so the assertion cannot be satisfied by any other
        // test's log records if the process is shared (e.g. plain `cargo test`).
        let start_ts = 424242;
        let mut txn = Transaction::new(
            Timestamp::from_version(start_ts),
            pd_client,
            TransactionOptions::new_optimistic(),
            Keyspace::Disable,
        );
        txn.put("key1".to_owned(), "value").await.unwrap();
        txn.commit().await.unwrap();

        let logs = CAPTURED_LOGS.lock().unwrap();
        assert!(
            logs.iter()
                .any(|line| line.contains("start_ts") && line.contains(&start_ts.to_string())),
            "expected a lifecycle log carrying start_ts {start_ts}; captured: {logs:?}"
        );
    }

    #[test]
    fn commit_outcome_unknown_errors_are_recognized() {
        use super::is_commit_outcome_unknown;

        // The case an `Error::Grpc`-only match would miss: every KV RPC dispatch
        // failure is `Error::GrpcAPI` since the tonic migration.
        assert!(is_commit_outcome_unknown(&crate::Error::GrpcAPI(
            tonic::Status::unavailable("no response received")
        )));
        // The server received the request but reports the raft apply outcome unknown.
        assert!(is_commit_outcome_unknown(&crate::Error::RegionError(
            Box::new(crate::proto::errorpb::Error {
                undetermined_result: Some(crate::proto::errorpb::UndeterminedResult::default()),
                ..Default::default()
            })
        )));
        // Determinate failures stay plain failures.
        assert!(!is_commit_outcome_unknown(&crate::Error::StringError(
            "rejected".to_owned()
        )));
        assert!(!is_commit_outcome_unknown(&crate::Error::RegionError(
            Box::new(crate::proto::errorpb::Error {
                server_is_busy: Some(crate::proto::errorpb::ServerIsBusy::default()),
                ..Default::default()
            })
        )));
    }

    /// The requests a mock client received, in order.
    type SentRequests = Arc<Mutex<Vec<Box<dyn Any + Send>>>>;

    /// Records the requests a transaction sends, answering each with an empty success.
    fn recording_pd_client() -> (Arc<MockPdClient>, SentRequests) {
        let sent: SentRequests = Arc::new(Mutex::new(Vec::new()));
        let sent_cloned = sent.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(r) = req.downcast_ref::<kvrpcpb::PessimisticLockRequest>() {
                    sent_cloned.lock().unwrap().push(Box::new(r.clone()));
                    Ok(Box::<kvrpcpb::PessimisticLockResponse>::default() as Box<dyn Any>)
                } else if let Some(r) = req.downcast_ref::<kvrpcpb::PrewriteRequest>() {
                    sent_cloned.lock().unwrap().push(Box::new(r.clone()));
                    Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>)
                } else if let Some(r) = req.downcast_ref::<kvrpcpb::CommitRequest>() {
                    sent_cloned.lock().unwrap().push(Box::new(r.clone()));
                    Ok(Box::<kvrpcpb::CommitResponse>::default() as Box<dyn Any>)
                } else if let Some(r) = req.downcast_ref::<kvrpcpb::BatchGetRequest>() {
                    sent_cloned.lock().unwrap().push(Box::new(r.clone()));
                    let pairs = r
                        .keys
                        .iter()
                        .map(|k| kvrpcpb::KvPair {
                            key: k.clone(),
                            value: b"latest".to_vec(),
                            ..Default::default()
                        })
                        .collect();
                    Ok(Box::new(kvrpcpb::BatchGetResponse {
                        pairs,
                        ..Default::default()
                    }) as Box<dyn Any>)
                } else if req.downcast_ref::<kvrpcpb::TxnHeartBeatRequest>().is_some() {
                    Ok(Box::<kvrpcpb::TxnHeartBeatResponse>::default() as Box<dyn Any>)
                } else {
                    Ok(Box::<kvrpcpb::PessimisticRollbackResponse>::default() as Box<dyn Any>)
                }
            },
        )));
        (pd_client, sent)
    }

    fn sent_of<T: Clone + 'static>(sent: &Mutex<Vec<Box<dyn Any + Send>>>) -> Vec<T> {
        sent.lock()
            .unwrap()
            .iter()
            .filter_map(|r| r.downcast_ref::<T>().cloned())
            .collect()
    }

    #[tokio::test]
    async fn shared_locks_are_acquired_and_prewritten_in_shared_mode() {
        let (pd_client, sent) = recording_pd_client();
        let mut txn = Transaction::new(
            Timestamp::from_version(10),
            pd_client,
            TransactionOptions::new_pessimistic()
                .use_async_commit()
                .try_one_pc()
                .heartbeat_option(HeartbeatOption::NoHeartbeat),
            Keyspace::Disable,
        );

        // A shared lock cannot be the primary lock.
        assert!(matches!(
            txn.lock_keys_shared(vec![b"parent".to_vec()]).await,
            Err(crate::Error::SharedLockWithoutPrimary)
        ));
        assert!(sent_of::<kvrpcpb::PessimisticLockRequest>(&sent).is_empty());

        txn.put(b"child".to_vec(), b"v".to_vec()).await.unwrap();
        txn.lock_keys_shared(vec![b"parent".to_vec(), b"child".to_vec()])
            .await
            .unwrap();
        let locks = sent_of::<kvrpcpb::PessimisticLockRequest>(&sent);
        let ops: Vec<(Vec<u8>, i32)> = locks
            .iter()
            .flat_map(|r| r.mutations.iter().map(|m| (m.key.clone(), m.op)))
            .collect();
        assert_eq!(
            ops,
            vec![
                // `child` is written already: it stays exclusive, and isn't locked again.
                (b"child".to_vec(), kvrpcpb::Op::PessimisticLock as i32),
                (
                    b"parent".to_vec(),
                    kvrpcpb::Op::SharedPessimisticLock as i32
                ),
            ]
        );
        assert!(locks.iter().all(|r| r.primary_lock == b"child".to_vec()));

        // No upgrade of a shared lock, by locking or by writing.
        assert!(matches!(
            txn.lock_keys(vec![b"parent".to_vec()]).await,
            Err(crate::Error::SharedLockUpgrade)
        ));
        assert!(matches!(
            txn.put(b"parent".to_vec(), b"x".to_vec()).await,
            Err(crate::Error::SharedLockUpgrade)
        ));

        txn.commit().await.unwrap();
        let prewrites = sent_of::<kvrpcpb::PrewriteRequest>(&sent);
        assert_eq!(prewrites.len(), 1);
        let prewrite = &prewrites[0];
        assert_eq!(prewrite.primary_lock, b"child".to_vec());
        // Async commit and 1PC are off for a transaction holding shared locks.
        assert!(!prewrite.use_async_commit);
        assert!(!prewrite.try_one_pc);
        let ops: Vec<(Vec<u8>, i32)> = prewrite
            .mutations
            .iter()
            .map(|m| (m.key.clone(), m.op))
            .collect();
        assert_eq!(
            ops,
            vec![
                (b"child".to_vec(), kvrpcpb::Op::Put as i32),
                (b"parent".to_vec(), kvrpcpb::Op::SharedLock as i32),
            ]
        );
        // The shared key is committed with the others.
        let committed: Vec<Vec<u8>> = sent_of::<kvrpcpb::CommitRequest>(&sent)
            .into_iter()
            .flat_map(|r| r.keys)
            .collect();
        assert!(committed.contains(&b"child".to_vec()));
    }

    #[tokio::test]
    async fn shared_keys_held_already_are_read_not_locked_again() {
        let (pd_client, sent) = recording_pd_client();
        let mut txn = Transaction::new(
            Timestamp::from_version(10),
            pd_client,
            TransactionOptions::new_pessimistic().heartbeat_option(HeartbeatOption::NoHeartbeat),
            Keyspace::Disable,
        );
        txn.put(b"child".to_vec(), b"v".to_vec()).await.unwrap();
        txn.lock_keys_shared(vec![b"parent".to_vec()])
            .await
            .unwrap();
        let locks_before = sent_of::<kvrpcpb::PessimisticLockRequest>(&sent).len();

        // The value is read at a fresh timestamp.
        let value = txn.get_for_share(b"parent".to_vec()).await.unwrap();
        assert_eq!(value, Some(b"latest".to_vec()));
        assert_eq!(
            sent_of::<kvrpcpb::PessimisticLockRequest>(&sent).len(),
            locks_before
        );
        let gets = sent_of::<kvrpcpb::BatchGetRequest>(&sent);
        assert_eq!(gets.len(), 1);
        assert_eq!(gets[0].keys, vec![b"parent".to_vec()]);
        // Read at a fresh timestamp from PD (the mock's is 0), not the start timestamp.
        assert_ne!(gets[0].version, 10);

        // Locking it again without reading sends nothing.
        txn.lock_keys_shared(vec![b"parent".to_vec()])
            .await
            .unwrap();
        assert_eq!(
            sent_of::<kvrpcpb::PessimisticLockRequest>(&sent).len(),
            locks_before
        );
        assert_eq!(sent_of::<kvrpcpb::BatchGetRequest>(&sent).len(), 1);

        // Inserting a shared key is an upgrade, whatever the buffer caches for it.
        assert!(matches!(
            txn.insert(b"parent".to_vec(), b"x".to_vec()).await,
            Err(crate::Error::SharedLockUpgrade)
        ));
        txn.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn shared_locks_need_a_held_primary() {
        let (pd_client, _sent) = recording_pd_client();
        let mut txn = Transaction::new(
            Timestamp::from_version(10),
            pd_client,
            TransactionOptions::new_pessimistic().heartbeat_option(HeartbeatOption::NoHeartbeat),
            Keyspace::Disable,
        );
        txn.lock_keys(vec![b"primary".to_vec()]).await.unwrap();
        // `primary_key` stays set when the lock is gone.
        txn.buffer.unlock(&crate::Key::from(b"primary".to_vec()));
        assert!(txn.buffer.get_primary_key().is_some());
        assert!(matches!(
            txn.lock_keys_shared(vec![b"parent".to_vec()]).await,
            Err(crate::Error::SharedLockWithoutPrimary)
        ));
        txn.rollback().await.unwrap();
    }

    #[rstest::rstest]
    #[case(Keyspace::Disable)]
    #[case(Keyspace::Enable { keyspace_id: 7 })]
    #[tokio::test]
    async fn keys_held_already_are_not_locked_again(#[case] keyspace: Keyspace) {
        use kvrpcpb::Op;

        let key = || b"held".to_vec();
        let value = || b"v".to_vec();
        for (write, expected) in [
            ("put", Op::Put),
            ("delete", Op::Del),
            ("batch_mutate", Op::Put),
            ("lock_keys", Op::Lock),
            ("get_for_update", Op::Lock),
            ("get_for_share", Op::Lock),
        ] {
            let (pd_client, sent) = recording_pd_client();
            let mut txn = Transaction::new(
                Timestamp::from_version(10),
                pd_client,
                TransactionOptions::new_pessimistic()
                    .heartbeat_option(HeartbeatOption::NoHeartbeat),
                keyspace,
            );
            txn.lock_keys(vec![key()]).await.unwrap();
            match write {
                "put" => txn.put(key(), value()).await.unwrap(),
                "delete" => txn.delete(key()).await.unwrap(),
                "batch_mutate" => txn
                    .batch_mutate([Mutation::Put(key().into(), value())])
                    .await
                    .unwrap(),
                "lock_keys" => txn.lock_keys(vec![key()]).await.unwrap(),
                "get_for_update" => {
                    let read = txn.get_for_update(key()).await.unwrap();
                    assert_eq!(read, Some(b"latest".to_vec()));
                }
                "get_for_share" => {
                    let read = txn.get_for_share(key()).await.unwrap();
                    assert_eq!(read, Some(b"latest".to_vec()));
                }
                _ => unreachable!(),
            }
            assert_eq!(
                sent_of::<kvrpcpb::PessimisticLockRequest>(&sent).len(),
                1,
                "{write}"
            );

            // Prewrite is told that the key is locked, so that TiKV looks for the lock.
            txn.commit().await.unwrap();
            let prewrites = sent_of::<kvrpcpb::PrewriteRequest>(&sent);
            assert_eq!(prewrites.len(), 1, "{write}");
            assert_eq!(prewrites[0].mutations.len(), 1, "{write}");
            assert_eq!(prewrites[0].mutations[0].op, expected as i32, "{write}");
            assert_eq!(
                prewrites[0].pessimistic_actions,
                vec![PessimisticAction::DoPessimisticCheck as i32],
                "{write}"
            );
        }
    }

    #[tokio::test]
    async fn new_keys_are_locked_beside_the_held_ones_that_are_read() {
        let (pd_client, sent) = recording_pd_client();
        let mut txn = Transaction::new(
            Timestamp::from_version(10),
            pd_client,
            TransactionOptions::new_pessimistic().heartbeat_option(HeartbeatOption::NoHeartbeat),
            Keyspace::Disable,
        );
        txn.lock_keys(vec![b"a".to_vec(), b"b".to_vec()])
            .await
            .unwrap();
        // The mock returns no values from lock requests, so the pairs are the ones read.
        let pairs = txn
            .batch_get_for_update(vec![b"b".to_vec(), b"c".to_vec()])
            .await
            .unwrap();
        assert_eq!(
            pairs,
            vec![crate::KvPair::new(b"b".to_vec(), b"latest".to_vec())]
        );
        let locked: Vec<Vec<Vec<u8>>> = sent_of::<kvrpcpb::PessimisticLockRequest>(&sent)
            .into_iter()
            .map(|r| r.mutations.into_iter().map(|m| m.key).collect())
            .collect();
        assert_eq!(
            locked,
            vec![vec![b"a".to_vec(), b"b".to_vec()], vec![b"c".to_vec()]]
        );
        let read: Vec<Vec<Vec<u8>>> = sent_of::<kvrpcpb::BatchGetRequest>(&sent)
            .into_iter()
            .map(|r| r.keys)
            .collect();
        assert_eq!(read, vec![vec![b"b".to_vec()]]);
        txn.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn keys_are_locked_as_they_were_at_a_timestamp() {
        let (pd_client, sent) = recording_pd_client();
        let options =
            TransactionOptions::new_pessimistic().heartbeat_option(HeartbeatOption::NoHeartbeat);
        let mut txn = Transaction::new(
            Timestamp::from_version(10),
            pd_client.clone(),
            options,
            Keyspace::Disable,
        );
        txn.lock_keys(vec![b"held".to_vec()]).await.unwrap();
        txn.lock_keys_shared(vec![b"shared".to_vec()])
            .await
            .unwrap();
        let before = sent_of::<kvrpcpb::PessimisticLockRequest>(&sent).len();
        let start = txn.start_timestamp();
        txn.lock_keys_at(
            vec![b"a".to_vec(), b"held".to_vec(), b"b".to_vec()],
            start.clone(),
        )
        .await
        .unwrap();
        // Once more: now they are all held.
        txn.lock_keys_at(vec![b"a".to_vec(), b"b".to_vec()], start.clone())
            .await
            .unwrap();
        let locks = sent_of::<kvrpcpb::PessimisticLockRequest>(&sent).split_off(before);
        assert_eq!(locks.len(), 1);
        assert_eq!(locks[0].for_update_ts, 10);
        assert!(!locks[0].return_values);
        let keys: Vec<Vec<u8>> = locks[0].mutations.iter().map(|m| m.key.clone()).collect();
        assert_eq!(keys, vec![b"a".to_vec(), b"b".to_vec()]);
        assert!(matches!(
            txn.lock_keys_at(vec![b"shared".to_vec()], start.clone())
                .await,
            Err(crate::Error::SharedLockUpgrade)
        ));
        txn.rollback().await.unwrap();

        let mut optimistic = Transaction::new(
            Timestamp::from_version(10),
            pd_client,
            TransactionOptions::new_optimistic(),
            Keyspace::Disable,
        );
        assert!(matches!(
            optimistic.lock_keys_at(vec![b"k".to_vec()], start).await,
            Err(crate::Error::InvalidTransactionType)
        ));
        optimistic.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn inserting_a_held_key_checks_that_it_is_absent() {
        // The recording mock has a value for each key that is read.
        for (before, expected) in [
            ("lock", Err(())),
            ("put", Err(())),
            ("delete", Ok(kvrpcpb::Op::Put)),
        ] {
            let (pd_client, sent) = recording_pd_client();
            let mut txn = Transaction::new(
                Timestamp::from_version(10),
                pd_client,
                TransactionOptions::new_pessimistic()
                    .heartbeat_option(HeartbeatOption::NoHeartbeat),
                Keyspace::Disable,
            );
            let key = b"k".to_vec();
            match before {
                "lock" => txn.lock_keys(vec![key.clone()]).await.unwrap(),
                "put" => txn.put(key.clone(), b"v".to_vec()).await.unwrap(),
                "delete" => txn.delete(key.clone()).await.unwrap(),
                _ => unreachable!(),
            }
            let inserted = txn.insert(key.clone(), b"new".to_vec()).await;
            assert_eq!(
                sent_of::<kvrpcpb::PessimisticLockRequest>(&sent).len(),
                1,
                "{before}"
            );
            match expected {
                Err(()) => {
                    assert!(
                        matches!(inserted, Err(crate::Error::DuplicateKeyInsertion)),
                        "{before}: {inserted:?}"
                    );
                    txn.rollback().await.unwrap();
                }
                Ok(op) => {
                    inserted.unwrap();
                    txn.commit().await.unwrap();
                    let prewrites = sent_of::<kvrpcpb::PrewriteRequest>(&sent);
                    assert_eq!(prewrites[0].mutations[0].op, op as i32, "{before}");
                    assert_eq!(prewrites[0].mutations[0].value, b"new".to_vec(), "{before}");
                }
            }
        }
    }

    #[tokio::test]
    async fn inserting_a_held_key_that_is_absent_keeps_the_insert() {
        let prewritten = Arc::new(Mutex::new(Vec::new()));
        let prewritten_cloned = prewritten.clone();
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if req
                    .downcast_ref::<kvrpcpb::PessimisticLockRequest>()
                    .is_some()
                {
                    Ok(Box::<kvrpcpb::PessimisticLockResponse>::default() as Box<dyn Any>)
                } else if req.downcast_ref::<kvrpcpb::BatchGetRequest>().is_some() {
                    Ok(Box::<kvrpcpb::BatchGetResponse>::default() as Box<dyn Any>)
                } else if let Some(r) = req.downcast_ref::<kvrpcpb::PrewriteRequest>() {
                    prewritten_cloned
                        .lock()
                        .unwrap()
                        .extend(r.mutations.iter().map(|m| m.op));
                    Ok(Box::<kvrpcpb::PrewriteResponse>::default() as Box<dyn Any>)
                } else {
                    Ok(Box::<kvrpcpb::CommitResponse>::default() as Box<dyn Any>)
                }
            },
        )));
        let mut txn = Transaction::new(
            Timestamp::from_version(10),
            pd_client,
            TransactionOptions::new_pessimistic().heartbeat_option(HeartbeatOption::NoHeartbeat),
            Keyspace::Disable,
        );
        txn.lock_keys(vec![b"k".to_vec()]).await.unwrap();
        txn.insert(b"k".to_vec(), b"v".to_vec()).await.unwrap();
        txn.commit().await.unwrap();
        assert_eq!(
            *prewritten.lock().unwrap(),
            vec![kvrpcpb::Op::Insert as i32]
        );
    }

    #[tokio::test]
    async fn a_failed_lock_request_keeps_the_locks_held_before_it() {
        let rolled_back = Arc::new(Mutex::new(Vec::new()));
        let rolled_back_cloned = rolled_back.clone();
        // Keys from 10 on are in another Region, where locking fails.
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            move |req: &dyn Any| {
                if let Some(r) = req.downcast_ref::<kvrpcpb::PessimisticLockRequest>() {
                    let mut resp = kvrpcpb::PessimisticLockResponse::default();
                    if r.mutations[0].key[0] >= 10 {
                        resp.errors.push(kvrpcpb::KeyError {
                            deadlock: Some(Default::default()),
                            ..Default::default()
                        });
                    }
                    Ok(Box::new(resp) as Box<dyn Any>)
                } else if let Some(r) = req.downcast_ref::<kvrpcpb::PessimisticRollbackRequest>() {
                    rolled_back_cloned.lock().unwrap().extend(r.keys.clone());
                    Ok(Box::<kvrpcpb::PessimisticRollbackResponse>::default() as Box<dyn Any>)
                } else {
                    unreachable!("no other request is sent")
                }
            },
        )));
        let mut txn = Transaction::new(
            Timestamp::from_version(10),
            pd_client,
            TransactionOptions::new_pessimistic().heartbeat_option(HeartbeatOption::NoHeartbeat),
            Keyspace::Disable,
        );
        let (held, new, refused) = (vec![1], vec![2], vec![20]);
        txn.lock_keys(vec![held.clone()]).await.unwrap();
        let result = txn
            .lock_keys(vec![held.clone(), new.clone(), refused.clone()])
            .await;
        assert!(result.is_err());
        assert_eq!(*rolled_back.lock().unwrap(), vec![new.clone()]);
        let holds = |k: &Vec<u8>| txn.buffer.is_locked_exclusive(&crate::Key::from(k.clone()));
        assert!(holds(&held));
        assert!(!holds(&new));
        assert!(!holds(&refused));
        txn.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn shared_locks_need_a_pessimistic_transaction() {
        let (pd_client, _sent) = recording_pd_client();
        let mut txn = Transaction::new(
            Timestamp::from_version(10),
            pd_client,
            TransactionOptions::new_optimistic(),
            Keyspace::Disable,
        );
        assert!(matches!(
            txn.lock_keys_shared(vec![b"k".to_vec()]).await,
            Err(crate::Error::InvalidTransactionType)
        ));
        assert!(matches!(
            txn.get_for_share(b"k".to_vec()).await,
            Err(crate::Error::InvalidTransactionType)
        ));
        txn.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn test_coprocessor_splits_by_region_in_key_order() {
        use crate::proto::coprocessor;
        use crate::transaction::CoprocessorOptions;

        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            |req: &dyn Any| {
                let req = req
                    .downcast_ref::<coprocessor::Request>()
                    .expect("coprocessor request");
                assert_eq!(req.tp, 201);
                assert_eq!(req.data, b"plan".to_vec());
                assert_eq!(req.start_ts, Timestamp::from_version(42).version());
                assert_eq!(req.paging_size, 7);
                assert_eq!(req.ranges.len(), 1);
                let range = req.ranges[0].clone();
                let mut resp = coprocessor::Response {
                    data: range.start.clone(),
                    ..Default::default()
                };
                // The middle Region stops early.
                if range.start == vec![10] {
                    resp.range = Some(coprocessor::KeyRange {
                        start: range.start,
                        end: vec![20],
                    });
                }
                Ok(Box::new(resp) as Box<dyn Any>)
            },
        )));
        let mut txn = Transaction::new(
            Timestamp::from_version(42),
            pd_client,
            TransactionOptions::new_optimistic().read_only(),
            Keyspace::Disable,
        );
        let resps = txn
            .coprocessor(
                201,
                b"plan".to_vec(),
                [vec![5u8]..vec![251u8]],
                CoprocessorOptions {
                    paging_size: 7,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let got: Vec<_> = resps
            .iter()
            .map(|r| (r.data.clone(), r.resume_key.clone()))
            .collect();
        assert_eq!(
            got,
            vec![
                (vec![5], None),
                (vec![10], Some(vec![20u8].into())),
                (vec![250, 250], None),
            ]
        );

        // At most `max_regions` Regions; the end of the covered part is the
        // resume key unless the last Region stopped earlier by itself.
        let capped = |n| {
            let mut txn = Transaction::new(
                Timestamp::from_version(42),
                txn.rpc.clone(),
                TransactionOptions::new_optimistic().read_only(),
                Keyspace::Disable,
            );
            async move {
                let resps = txn
                    .coprocessor(
                        201,
                        b"plan".to_vec(),
                        [vec![5u8]..vec![251u8]],
                        CoprocessorOptions {
                            paging_size: 7,
                            max_regions: n,
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                resps
                    .iter()
                    .map(|r| (r.data.clone(), r.resume_key.clone()))
                    .collect::<Vec<_>>()
            }
        };
        assert_eq!(capped(1).await, vec![(vec![5], Some(vec![10u8].into()))]);
        assert_eq!(
            capped(2).await,
            vec![(vec![5], None), (vec![10], Some(vec![20u8].into()))]
        );
        assert_eq!(capped(3).await, got);
        assert_eq!(capped(9).await, got);
    }

    #[tokio::test]
    async fn test_coprocessor_over_several_ranges() {
        use crate::proto::coprocessor;
        use crate::transaction::CoprocessorOptions;

        // The Regions are ..10, 10..250, 250,250.. (with a gap before the last
        // one). Each request stops one key after its start.
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            |req: &dyn Any| {
                let req = req.downcast_ref::<coprocessor::Request>().unwrap();
                let context = req.context.as_ref().unwrap();
                assert!(context.region_id > 0);
                assert_eq!(context.priority, kvrpcpb::CommandPri::Low as i32);
                assert!(context.not_fill_cache);
                let [range] = &req.ranges[..] else {
                    panic!("{} ranges for a Region", req.ranges.len())
                };
                let mut resume = range.start.clone();
                resume.push(0);
                Ok(Box::new(coprocessor::Response {
                    data: range.start.clone(),
                    range: Some(coprocessor::KeyRange {
                        start: range.start.clone(),
                        end: resume,
                    }),
                    ..Default::default()
                }) as Box<dyn Any>)
            },
        )));
        let run = |ranges: Vec<std::ops::Range<Vec<u8>>>, max_regions| {
            let mut txn = Transaction::new(
                Timestamp::from_version(42),
                pd_client.clone(),
                TransactionOptions::new_optimistic().read_only(),
                Keyspace::Disable,
            );
            async move {
                let options = CoprocessorOptions {
                    max_regions,
                    background: true,
                    ..Default::default()
                };
                let resps = txn.coprocessor(201, Vec::new(), ranges, options).await;
                let key = |k: crate::Key| Vec::<u8>::from(k);
                resps
                    .unwrap()
                    .into_iter()
                    .map(|r| {
                        assert_eq!(r.data, key(r.start.clone()));
                        (key(r.start), key(r.end), r.resume_key.map(key))
                    })
                    .collect::<Vec<_>>()
            }
        };
        let part = |start: &[u8], end: &[u8]| {
            let resume = [start, &[0]].concat();
            (start.to_vec(), end.to_vec(), Some(resume))
        };
        // In the order of the ranges, each of them by Region.
        let ranges = vec![vec![20]..vec![30], vec![5]..vec![15], vec![100]..vec![110]];
        let all = [
            part(&[20], &[30]),
            part(&[5], &[10]),
            part(&[10], &[15]),
            part(&[100], &[110]),
        ];
        assert_eq!(run(ranges.clone(), 0).await, all);
        assert_eq!(run(ranges.clone(), 4).await, all);
        // Up to a number of Regions, in the same order.
        assert_eq!(run(ranges.clone(), 3).await, all[..3]);
        assert_eq!(run(ranges.clone(), 2).await, all[..2]);
        assert_eq!(run(ranges, 1).await, all[..1]);
        assert_eq!(run(Vec::new(), 1).await, []);
        // A range without an end has parts up to the last one, which has none.
        let open = run(vec![vec![5]..Vec::new()], 0).await;
        assert_eq!(open.last().unwrap().1, Vec::<u8>::new());
    }

    /// Without a limit of its own, a Region that answered for all of its part
    /// leaves the rest to the next call.
    #[tokio::test]
    async fn test_coprocessor_says_where_the_next_range_starts() {
        use crate::proto::coprocessor;
        use crate::transaction::CoprocessorOptions;

        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            |req: &dyn Any| {
                let req = req.downcast_ref::<coprocessor::Request>().unwrap();
                // Nobody asked for it.
                assert_eq!(req.context.as_ref().unwrap().priority, 0);
                assert!(!req.context.as_ref().unwrap().not_fill_cache);
                Ok(Box::new(coprocessor::Response::default()) as Box<dyn Any>)
            },
        )));
        let mut txn = Transaction::new(
            Timestamp::from_version(42),
            pd_client,
            TransactionOptions::new_optimistic().read_only(),
            Keyspace::Disable,
        );
        for (max_regions, resume) in [(1, Some(vec![12u8])), (2, None)] {
            let options = CoprocessorOptions {
                max_regions,
                ..Default::default()
            };
            let ranges = [vec![5u8]..vec![7u8], vec![12u8]..vec![13u8]];
            let resps = txn.coprocessor(201, Vec::new(), ranges, options).await;
            let resps = resps.unwrap();
            assert_eq!(resps.len(), max_regions);
            let last = resps.last().unwrap().resume_key.clone();
            assert_eq!(last, resume.map(Into::into));
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_coprocessor_bounds_regions_in_flight() {
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;

        use crate::proto::coprocessor;
        use crate::transaction::CoprocessorOptions;

        static IN_FLIGHT: AtomicUsize = AtomicUsize::new(0);
        static MOST: AtomicUsize = AtomicUsize::new(0);
        let pd_client = Arc::new(MockPdClient::new(MockKvClient::with_dispatch_hook(
            |req: &dyn Any| {
                let req = req
                    .downcast_ref::<coprocessor::Request>()
                    .expect("coprocessor request");
                let now = IN_FLIGHT.fetch_add(1, Ordering::SeqCst) + 1;
                MOST.fetch_max(now, Ordering::SeqCst);
                std::thread::sleep(std::time::Duration::from_millis(50));
                IN_FLIGHT.fetch_sub(1, Ordering::SeqCst);
                let resp = coprocessor::Response {
                    data: req.ranges[0].start.clone(),
                    ..Default::default()
                };
                Ok(Box::new(resp) as Box<dyn Any>)
            },
        )));
        for concurrency in [1, 2] {
            MOST.store(0, Ordering::SeqCst);
            let mut txn = Transaction::new(
                Timestamp::from_version(42),
                pd_client.clone(),
                TransactionOptions::new_optimistic().read_only(),
                Keyspace::Disable,
            );
            let resps = txn
                .coprocessor(
                    201,
                    b"plan".to_vec(),
                    [vec![5u8]..vec![251u8]],
                    CoprocessorOptions {
                        concurrency,
                        ..Default::default()
                    },
                )
                .await
                .unwrap();
            // Still one response per Region, in key order.
            let got: Vec<_> = resps.into_iter().map(|r| r.data).collect();
            assert_eq!(got, vec![vec![5], vec![10], vec![250, 250]]);
            let most = MOST.load(Ordering::SeqCst);
            assert!(
                (1..=concurrency).contains(&most),
                "{most} Regions in flight with concurrency {concurrency}"
            );
        }
    }
}
