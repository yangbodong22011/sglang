// SPDX-FileCopyrightText: Copyright (c) 2026 The SGLang Authors
// SPDX-License-Identifier: Apache-2.0

//! Valkey Radix Tree adapter for Router prefix queries and recoverable KV events.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;

use redis::aio::ConnectionManager;
use redis::Value;
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;
use tracing::{info, warn};
use zeromq::{Socket, SocketRecv, SubSocket};

use crate::bridge::{decode_event_batch, Action, BridgeError};
use crate::client::{PrefixIndex, PrefixIndexError, PrefixMatch, PrefixOutcome};
use crate::pb::WorkerCacheSpec;
use crate::recovery::{BridgeFleetConfig, BridgeWorkerConfig};
use crate::replay::fetch_replay;
use crate::snapshot::{fetch_snapshot_v2, PlacementSnapshot, SnapshotMetadata};
use crate::{compute_worker_prefix, BlockComponents};

const RECORD_VERSION: u8 = 1;
const HASH_BYTES: usize = std::mem::size_of::<i64>();
const SUBSCRIPTION_SETTLE: Duration = Duration::from_millis(50);
const BARRIER_TIMEOUT: Duration = Duration::from_secs(5);
const HEALTH_INTERVAL: Duration = Duration::from_secs(1);
const RECONNECT_MIN: Duration = Duration::from_millis(100);
const RECONNECT_MAX: Duration = Duration::from_secs(2);
const MAX_SNAPSHOT_PATHS: usize = 250_000;
const EPOCH_MARKER: &[u8] = b"\x00sgl-kv-epoch=";
const BARRIER_MARKER: &[u8] = b"\x00sgl-kv-snapshot=";

#[derive(Debug, Clone)]
pub struct ValkeyRadixConfig {
    pub url: String,
    pub key: Vec<u8>,
    pub query_deadline: Duration,
    pub max_inflight: usize,
}

#[derive(Debug, thiserror::Error)]
pub enum ValkeyRadixError {
    #[error("invalid Valkey Radix configuration: {0}")]
    Config(String),
    #[error("Valkey command failed: {0}")]
    Redis(#[from] redis::RedisError),
    #[error("Valkey Radix response is invalid: {0}")]
    Response(String),
    #[error("Valkey placement value is invalid: {0}")]
    Decode(String),
    #[error("Worker snapshot failed: {0}")]
    Snapshot(String),
    #[error("Worker live stream failed: {0}")]
    Zmq(#[from] zeromq::ZmqError),
    #[error("Worker replay failed: {0}")]
    Replay(String),
    #[error("Worker identity request failed: {0}")]
    Http(String),
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
struct StoredCacheSpec {
    version: u32,
    components: u32,
    swa_window_tokens: u32,
    full_tier_mask: u32,
    swa_tier_mask: u32,
    mamba_tier_mask: u32,
}

impl From<&crate::snapshot::SnapshotCacheSpec> for StoredCacheSpec {
    fn from(spec: &crate::snapshot::SnapshotCacheSpec) -> Self {
        Self {
            version: spec.version,
            components: spec.components,
            swa_window_tokens: spec.swa_window_tokens,
            full_tier_mask: spec.full_tier_mask,
            swa_tier_mask: spec.swa_tier_mask,
            mamba_tier_mask: spec.mamba_tier_mask,
        }
    }
}

impl From<StoredCacheSpec> for WorkerCacheSpec {
    fn from(spec: StoredCacheSpec) -> Self {
        Self {
            version: spec.version,
            components: spec.components,
            swa_window_tokens: spec.swa_window_tokens,
            full_tier_mask: spec.full_tier_mask,
            swa_tier_mask: spec.swa_tier_mask,
            mamba_tier_mask: spec.mamba_tier_mask,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct StoredPlacement {
    version: u8,
    worker_generation: String,
    block_size: u32,
    cache_spec: StoredCacheSpec,
    tier_masks: Vec<(i32, u32)>,
}

impl StoredPlacement {
    fn encode(&self) -> Result<Vec<u8>, ValkeyRadixError> {
        rmp_serde::to_vec(self).map_err(|error| ValkeyRadixError::Decode(error.to_string()))
    }

    fn decode(bytes: &[u8]) -> Result<Self, ValkeyRadixError> {
        let value: Self = rmp_serde::from_slice(bytes)
            .map_err(|error| ValkeyRadixError::Decode(error.to_string()))?;
        if value.version != RECORD_VERSION || value.worker_generation.is_empty() {
            return Err(ValkeyRadixError::Decode(
                "unsupported record version or empty generation".into(),
            ));
        }
        Ok(value)
    }
}

pub struct ValkeyRadixPrefixIndex {
    connection: ConnectionManager,
    key: Vec<u8>,
    deadline: Duration,
    inflight: Semaphore,
}

impl std::fmt::Debug for ValkeyRadixPrefixIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ValkeyRadixPrefixIndex")
            .field("key_bytes", &self.key.len())
            .field("deadline", &self.deadline)
            .finish_non_exhaustive()
    }
}

impl ValkeyRadixPrefixIndex {
    pub async fn connect(config: ValkeyRadixConfig) -> Result<Self, ValkeyRadixError> {
        if config.url.trim().is_empty() || config.key.is_empty() || config.max_inflight == 0 {
            return Err(ValkeyRadixError::Config(
                "url, key and positive max_inflight are required".into(),
            ));
        }
        let client = redis::Client::open(config.url.as_str())?;
        let connection =
            tokio::time::timeout(config.query_deadline, ConnectionManager::new(client))
                .await
                .map_err(|_| ValkeyRadixError::Config("initial connection timed out".into()))??;
        Ok(Self {
            connection,
            key: config.key,
            deadline: config.query_deadline,
            inflight: Semaphore::new(config.max_inflight),
        })
    }

    async fn query(
        &self,
        hashes: &[i64],
        eligible: &[String],
    ) -> Result<PrefixOutcome, PrefixIndexError> {
        if hashes.is_empty() || eligible.is_empty() {
            return Ok(PrefixOutcome::Empty);
        }
        let query_path = encode_hash_path(hashes);
        let mut command = redis::cmd("RPREFIXES");
        command
            .arg(&self.key)
            .arg(&query_path)
            .arg("LENGTHS")
            .arg("FIELDS")
            .arg(eligible.len());
        for worker in eligible {
            command.arg(worker.as_bytes());
        }
        command
            .arg("COUNT")
            .arg(hashes.len())
            .arg("MAXLEN")
            .arg(query_path.len());
        let mut connection = self.connection.clone();
        let response =
            tokio::time::timeout(self.deadline, command.query_async::<Value>(&mut connection))
                .await
                .map_err(|_| PrefixIndexError::Timeout)?
                .map_err(map_redis_query_error)?;
        let outcome = decode_prefix_response(response, hashes.len(), eligible)
            .map_err(|_| PrefixIndexError::Rejected(tonic::Code::DataLoss))?;
        tracing::debug!(
            query_blocks = hashes.len(),
            first_hash = ?hashes.first(),
            last_hash = ?hashes.last(),
            eligible_workers = eligible.len(),
            ?outcome,
            "Valkey Radix prefix query completed"
        );
        Ok(outcome)
    }
}

#[tonic::async_trait]
impl PrefixIndex for ValkeyRadixPrefixIndex {
    async fn match_prefix(&self, _hashes: Vec<i64>) -> Result<PrefixOutcome, PrefixIndexError> {
        // Router calls the eligible-worker form. Refuse an unbounded field scan
        // instead of returning every placement owner in the tree.
        Err(PrefixIndexError::Rejected(tonic::Code::InvalidArgument))
    }

    async fn match_prefix_for_workers(
        &self,
        hashes: Vec<i64>,
        eligible_worker_addresses: Vec<String>,
    ) -> Result<PrefixOutcome, PrefixIndexError> {
        let _permit = self
            .inflight
            .try_acquire()
            .map_err(|_| PrefixIndexError::Overloaded)?;
        self.query(&hashes, &eligible_worker_addresses).await
    }
}

fn map_redis_query_error(error: redis::RedisError) -> PrefixIndexError {
    if error.is_timeout() {
        PrefixIndexError::Timeout
    } else if error.is_connection_refusal() || error.is_connection_dropped() {
        PrefixIndexError::Unreachable
    } else {
        PrefixIndexError::Rejected(tonic::Code::Unknown)
    }
}

fn encode_hash_path(hashes: &[i64]) -> Vec<u8> {
    let mut path = Vec::with_capacity(hashes.len() * HASH_BYTES);
    for hash in hashes {
        path.extend_from_slice(&hash.to_be_bytes());
    }
    path
}

fn effective_component_mask(mask: Option<u32>, worker_components: u32) -> u32 {
    mask.filter(|mask| *mask != 0).unwrap_or(worker_components)
}

fn value_array(value: Value, context: &str) -> Result<Vec<Value>, ValkeyRadixError> {
    match value {
        Value::Array(values) => Ok(values),
        _ => Err(ValkeyRadixError::Response(format!(
            "{context} must be an array"
        ))),
    }
}

fn value_integer(value: Value, context: &str) -> Result<usize, ValkeyRadixError> {
    match value {
        Value::Int(value) => usize::try_from(value)
            .map_err(|_| ValkeyRadixError::Response(format!("{context} is negative"))),
        Value::BulkString(value) => std::str::from_utf8(&value)
            .ok()
            .and_then(|value| value.parse().ok())
            .ok_or_else(|| ValkeyRadixError::Response(format!("{context} is not an integer"))),
        _ => Err(ValkeyRadixError::Response(format!(
            "{context} must be an integer"
        ))),
    }
}

fn value_bytes(value: Value, context: &str) -> Result<Option<Vec<u8>>, ValkeyRadixError> {
    match value {
        Value::Nil => Ok(None),
        Value::BulkString(value) => Ok(Some(value)),
        Value::SimpleString(value) => Ok(Some(value.into_bytes())),
        _ => Err(ValkeyRadixError::Response(format!(
            "{context} must be a bulk string or null"
        ))),
    }
}

fn decode_prefix_response(
    response: Value,
    query_blocks: usize,
    eligible: &[String],
) -> Result<PrefixOutcome, ValkeyRadixError> {
    #[derive(Debug)]
    struct Candidate {
        spec: WorkerCacheSpec,
        blocks: Vec<Option<BlockComponents>>,
    }

    let entries = value_array(response, "RPREFIXES response")?;
    let mut candidates: HashMap<(usize, String), Candidate> = HashMap::new();
    for entry in entries {
        let mut pair = value_array(entry, "RPREFIXES entry")?;
        if pair.len() != 2 {
            return Err(ValkeyRadixError::Response(
                "RPREFIXES entry must contain length and values".into(),
            ));
        }
        let values = value_array(pair.pop().unwrap(), "RPREFIXES values")?;
        let path_len = value_integer(pair.pop().unwrap(), "RPREFIXES path length")?;
        if path_len == 0 || path_len % HASH_BYTES != 0 || path_len / HASH_BYTES > query_blocks {
            return Err(ValkeyRadixError::Response(
                "RPREFIXES returned a non-block-aligned path".into(),
            ));
        }
        if values.len() != eligible.len() {
            return Err(ValkeyRadixError::Response(
                "RPREFIXES FIELDS result is not aligned".into(),
            ));
        }
        let block_index = path_len / HASH_BYTES - 1;
        for (worker_index, value) in values.into_iter().enumerate() {
            let Some(bytes) = value_bytes(value, "placement value")? else {
                continue;
            };
            let placement = StoredPlacement::decode(&bytes)?;
            let spec: WorkerCacheSpec = placement.cache_spec.into();
            let candidate = candidates
                .entry((worker_index, placement.worker_generation.clone()))
                .or_insert_with(|| Candidate {
                    spec,
                    blocks: vec![None; query_blocks],
                });
            if candidate.spec != spec {
                return Err(ValkeyRadixError::Decode(
                    "one Worker generation carries conflicting cache specs".into(),
                ));
            }
            candidate.blocks[block_index] = Some(BlockComponents {
                token_count: placement.block_size,
                tier_masks: placement.tier_masks,
            });
        }
    }

    let mut matches = Vec::new();
    for ((worker_index, generation), candidate) in candidates {
        let prefix = compute_worker_prefix(Some(&candidate.spec), &candidate.blocks);
        if prefix > 0 {
            matches.push(PrefixMatch {
                address: eligible[worker_index].clone(),
                matched_prefix_blocks: prefix,
                worker_id: eligible[worker_index].clone(),
                stream_id: None,
                worker_generation: generation,
            });
        }
    }
    if matches.is_empty() {
        return Ok(PrefixOutcome::Empty);
    }
    matches.sort_by_key(|entry| std::cmp::Reverse(entry.matched_prefix_blocks));
    let best_prefix_blocks = matches[0].matched_prefix_blocks;
    Ok(PrefixOutcome::Matched {
        matches,
        best_prefix_blocks,
    })
}

#[derive(Debug, Clone)]
pub struct ValkeyBridgeFleetConfig {
    pub url: String,
    pub key: Vec<u8>,
    pub workers: Vec<BridgeWorkerConfig>,
}

impl ValkeyBridgeFleetConfig {
    pub fn from_env() -> Result<Option<Self>, ValkeyRadixError> {
        let Some(url) = std::env::var("VALKEY_URL")
            .ok()
            .filter(|value| !value.trim().is_empty())
        else {
            return Ok(None);
        };
        let key = std::env::var("VALKEY_RADIX_KEY")
            .map_err(|_| ValkeyRadixError::Config("VALKEY_RADIX_KEY is required".into()))?
            .into_bytes();
        if key.is_empty() {
            return Err(ValkeyRadixError::Config(
                "VALKEY_RADIX_KEY must not be empty".into(),
            ));
        }
        let fleet = BridgeFleetConfig::from_env()
            .map_err(|error| ValkeyRadixError::Config(error.to_string()))?
            .ok_or_else(|| {
                ValkeyRadixError::Config(
                    "KV_INDEXER_WORKERS_JSON is required for Valkey Bridge mode".into(),
                )
            })?;
        Ok(Some(Self {
            url,
            key,
            workers: fleet.workers,
        }))
    }
}

#[derive(Debug, Clone)]
struct OwnedBlock {
    path: Vec<u8>,
    parent: Option<i64>,
    block_size: u32,
    tier_masks: BTreeMap<i32, u32>,
}

#[derive(Debug, Clone)]
struct ValkeyWorkerState {
    generation: String,
    spec: StoredCacheSpec,
    default_block_size: u32,
    blocks: HashMap<i64, OwnedBlock>,
}

impl ValkeyWorkerState {
    fn value(&self, block: &OwnedBlock) -> StoredPlacement {
        StoredPlacement {
            version: RECORD_VERSION,
            worker_generation: self.generation.clone(),
            block_size: block.block_size.max(self.default_block_size),
            cache_spec: self.spec,
            tier_masks: block
                .tier_masks
                .iter()
                .map(|(tier, mask)| (*tier, *mask))
                .collect(),
        }
    }
}

pub async fn run_valkey_bridge_fleet_until<F>(
    config: ValkeyBridgeFleetConfig,
    shutdown: F,
) -> Result<(), ValkeyRadixError>
where
    F: std::future::Future<Output = ()>,
{
    let client = redis::Client::open(config.url.as_str())?;
    let connection = ConnectionManager::new(client).await?;
    let mut tasks = tokio::task::JoinSet::new();
    for worker in config.workers {
        tasks.spawn(supervise_valkey_worker(
            connection.clone(),
            config.key.clone(),
            worker,
        ));
    }
    tokio::pin!(shutdown);
    tokio::select! {
        _ = &mut shutdown => {
            tasks.abort_all();
            while tasks.join_next().await.is_some() {}
            Ok(())
        }
        result = tasks.join_next() => match result {
            Some(Ok(result)) => result,
            Some(Err(error)) => Err(ValkeyRadixError::Config(format!("Valkey Bridge task failed: {error}"))),
            None => Err(ValkeyRadixError::Config("Valkey Bridge fleet exited".into())),
        }
    }
}

async fn supervise_valkey_worker(
    connection: ConnectionManager,
    key: Vec<u8>,
    worker: BridgeWorkerConfig,
) -> Result<(), ValkeyRadixError> {
    let mut delay = RECONNECT_MIN;
    loop {
        match recover_and_stream_valkey(connection.clone(), &key, &worker).await {
            Ok(()) => return Ok(()),
            Err(error) => {
                warn!(worker_id = %worker.worker_id, %error, retry_in = ?delay, "Valkey Worker stream lost; resnapshotting");
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(RECONNECT_MAX);
            }
        }
    }
}

async fn recover_and_stream_valkey(
    mut connection: ConnectionManager,
    key: &[u8],
    worker: &BridgeWorkerConfig,
) -> Result<(), ValkeyRadixError> {
    let mut subscriber = SubSocket::new();
    subscriber.subscribe(&worker.event_topic).await?;
    subscriber.connect(&worker.event_endpoint).await?;
    tokio::time::sleep(SUBSCRIPTION_SETTLE).await;

    let snapshot = fetch_snapshot_v2(&worker.snapshot_endpoint, worker.dp_rank)
        .await
        .map_err(|error| ValkeyRadixError::Snapshot(error.to_string()))?;
    let epoch = snapshot.header.epoch.clone();
    let barrier_seq = snapshot.header.barrier_seq as u64;
    let barrier_id = snapshot.header.barrier_id.clone();
    tokio::time::timeout(BARRIER_TIMEOUT, async {
        loop {
            let message = subscriber.recv().await?;
            let frame = parse_live_message(&message.into_vec())?;
            if frame.epoch.as_deref() != Some(epoch.as_str()) {
                continue;
            }
            if frame.seq == barrier_seq && frame.barrier_id.as_deref() == Some(barrier_id.as_str())
            {
                return Ok::<(), ValkeyRadixError>(());
            }
            if frame.seq > barrier_seq {
                return Err(ValkeyRadixError::Decode(
                    "snapshot barrier was missed".into(),
                ));
            }
        }
    })
    .await
    .map_err(|_| ValkeyRadixError::Snapshot("snapshot barrier timed out".into()))??;

    let mut state = build_snapshot_state(worker, &snapshot)?;
    replace_worker_snapshot(&mut connection, key, &worker.worker_address, &state).await?;
    info!(worker_id = %worker.worker_id, generation = %state.generation, "Valkey Radix snapshot installed; stream READY");

    let mut expected = barrier_seq.saturating_add(1);
    let mut health = tokio::time::interval(HEALTH_INTERVAL);
    health.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    health.tick().await;
    loop {
        let message = tokio::select! {
            message = subscriber.recv() => message?,
            _ = health.tick() => {
                let current = fetch_worker_generation(&worker.worker_address).await?;
                if current != state.generation {
                    return Err(ValkeyRadixError::Decode("Worker generation changed".into()));
                }
                continue;
            }
        };
        let frame = parse_live_message(&message.into_vec())?;
        if frame.epoch.as_deref() != Some(epoch.as_str()) {
            return Err(ValkeyRadixError::Decode("Worker epoch changed".into()));
        }
        if frame.seq < expected {
            continue;
        }
        if frame.seq > expected {
            let endpoint = worker.replay_endpoint.as_deref().ok_or_else(|| {
                ValkeyRadixError::Replay("sequence gap without replay endpoint".into())
            })?;
            let replayed = fetch_replay(endpoint, &epoch, expected, frame.seq)
                .await
                .map_err(|error| ValkeyRadixError::Replay(error.to_string()))?;
            for batch in replayed {
                apply_live_batch(
                    &mut connection,
                    key,
                    &worker.worker_address,
                    &mut state,
                    &batch.payload,
                )
                .await?;
                expected = expected.saturating_add(1);
            }
        }
        apply_live_batch(
            &mut connection,
            key,
            &worker.worker_address,
            &mut state,
            &frame.payload,
        )
        .await?;
        expected = expected.saturating_add(1);
    }
}

fn build_snapshot_state(
    worker: &BridgeWorkerConfig,
    snapshot: &PlacementSnapshot,
) -> Result<ValkeyWorkerState, ValkeyRadixError> {
    let metadata = snapshot
        .header
        .metadata
        .as_ref()
        .ok_or_else(|| ValkeyRadixError::Snapshot("Snapshot v2 metadata is required".into()))?;
    validate_identity(worker, metadata)?;
    let mut blocks: HashMap<i64, OwnedBlock> = HashMap::new();
    for placement in &snapshot.placements {
        let entry = blocks
            .entry(placement.block_hash)
            .or_insert_with(|| OwnedBlock {
                path: Vec::new(),
                parent: placement.parent_block_hash,
                block_size: placement.block_size.max(worker.page_size),
                tier_masks: BTreeMap::new(),
            });
        let block_size = placement.block_size.max(worker.page_size);
        if entry.parent != placement.parent_block_hash || entry.block_size != block_size {
            return Err(ValkeyRadixError::Snapshot(
                "one block carries conflicting parent or size metadata".into(),
            ));
        }
        entry
            .tier_masks
            .entry(placement.tier)
            .and_modify(|mask| {
                *mask |= effective_component_mask(
                    Some(placement.component_mask),
                    metadata.cache_spec.components,
                )
            })
            .or_insert_with(|| {
                effective_component_mask(
                    Some(placement.component_mask),
                    metadata.cache_spec.components,
                )
            });
    }
    let hashes: Vec<i64> = blocks.keys().copied().collect();
    for hash in hashes {
        let path = resolve_snapshot_path(hash, &blocks, &mut HashSet::new())?;
        blocks.get_mut(&hash).unwrap().path = path;
    }
    Ok(ValkeyWorkerState {
        generation: metadata.worker_generation.clone(),
        spec: StoredCacheSpec::from(&metadata.cache_spec),
        default_block_size: worker.page_size,
        blocks,
    })
}

fn validate_identity(
    worker: &BridgeWorkerConfig,
    metadata: &SnapshotMetadata,
) -> Result<(), ValkeyRadixError> {
    if metadata.namespace != worker.namespace
        || metadata.worker_id != worker.worker_id
        || metadata.model != worker.model
        || metadata.hash_schema_version != worker.hash_schema_version
        || metadata.page_size != worker.page_size
        || metadata.is_bigram != worker.is_bigram
    {
        return Err(ValkeyRadixError::Snapshot(
            "Snapshot identity does not match Bridge configuration".into(),
        ));
    }
    Ok(())
}

fn resolve_snapshot_path(
    hash: i64,
    blocks: &HashMap<i64, OwnedBlock>,
    visiting: &mut HashSet<i64>,
) -> Result<Vec<u8>, ValkeyRadixError> {
    if !visiting.insert(hash) {
        return Err(ValkeyRadixError::Snapshot("Snapshot parent cycle".into()));
    }
    let block = blocks
        .get(&hash)
        .ok_or_else(|| ValkeyRadixError::Snapshot("Snapshot parent is missing".into()))?;
    let mut path = match block.parent {
        Some(parent) => resolve_snapshot_path(parent, blocks, visiting)?,
        None => Vec::new(),
    };
    path.extend_from_slice(&hash.to_be_bytes());
    visiting.remove(&hash);
    Ok(path)
}

async fn scan_paths(
    connection: &mut ConnectionManager,
    key: &[u8],
) -> Result<HashSet<Vec<u8>>, ValkeyRadixError> {
    let mut cursor = b"0".to_vec();
    let mut paths = HashSet::new();
    loop {
        let response: Value = redis::cmd("RSCAN")
            .arg(key)
            .arg(&cursor)
            .arg("COUNT")
            .arg(1024)
            .query_async(connection)
            .await?;
        let mut pair = value_array(response, "RSCAN response")?;
        if pair.len() != 2 {
            return Err(ValkeyRadixError::Response(
                "RSCAN response must contain cursor and paths".into(),
            ));
        }
        let entries = value_array(pair.pop().unwrap(), "RSCAN paths")?;
        cursor = value_bytes(pair.pop().unwrap(), "RSCAN cursor")?.unwrap_or_default();
        for entry in entries {
            if let Some(path) = value_bytes(entry, "RSCAN path")? {
                paths.insert(path);
            }
        }
        if cursor == b"0" {
            break;
        }
    }
    Ok(paths)
}

async fn replace_worker_snapshot(
    connection: &mut ConnectionManager,
    key: &[u8],
    field: &str,
    state: &ValkeyWorkerState,
) -> Result<(), ValkeyRadixError> {
    if state.blocks.len() > MAX_SNAPSHOT_PATHS {
        return Err(ValkeyRadixError::Snapshot(format!(
            "Snapshot contains {} paths, limit is {MAX_SNAPSHOT_PATHS}",
            state.blocks.len()
        )));
    }
    let previous = scan_paths(connection, key).await?;
    let current: HashSet<Vec<u8>> = state
        .blocks
        .values()
        .map(|block| block.path.clone())
        .collect();
    let mut pipeline = redis::pipe();
    pipeline.atomic();
    let mut blocks: Vec<_> = state.blocks.values().collect();
    blocks.sort_by_key(|block| block.path.len());
    for block in blocks {
        pipeline
            .cmd("RSET")
            .arg(key)
            .arg(&block.path)
            .arg(field.as_bytes())
            .arg(state.value(block).encode()?)
            .ignore();
    }
    for path in previous.difference(&current) {
        pipeline
            .cmd("RDEL")
            .arg(key)
            .arg(path)
            .arg(field.as_bytes())
            .ignore();
    }
    pipeline.query_async::<()>(connection).await?;
    Ok(())
}

async fn apply_live_batch(
    connection: &mut ConnectionManager,
    key: &[u8],
    field: &str,
    state: &mut ValkeyWorkerState,
    payload: &[u8],
) -> Result<(), ValkeyRadixError> {
    let actions = decode_event_batch(payload).map_err(map_bridge_decode)?;
    let mut next = state.clone();
    let mut writes: HashMap<Vec<u8>, Option<Vec<u8>>> = HashMap::new();
    for action in actions.actions {
        match action {
            Action::Report {
                tier,
                hashes,
                parents,
                masks,
                block_sizes,
            } => {
                for index in 0..hashes.len() {
                    let hash = hashes[index];
                    let parent = parents[index];
                    let path = if let Some(existing) = next.blocks.get(&hash) {
                        if existing.parent != parent {
                            return Err(ValkeyRadixError::Decode(
                                "Live block parent changed".into(),
                            ));
                        }
                        existing.path.clone()
                    } else {
                        let mut path = match parent {
                            Some(parent) => next
                                .blocks
                                .get(&parent)
                                .map(|block| block.path.clone())
                                .ok_or_else(|| {
                                    ValkeyRadixError::Decode("Live parent path is missing".into())
                                })?,
                            None => Vec::new(),
                        };
                        path.extend_from_slice(&hash.to_be_bytes());
                        path
                    };
                    let encoded = {
                        let block = next.blocks.entry(hash).or_insert_with(|| OwnedBlock {
                            path: path.clone(),
                            parent,
                            block_size: block_sizes[index]
                                .filter(|size| *size > 0)
                                .unwrap_or(next.default_block_size),
                            tier_masks: BTreeMap::new(),
                        });
                        if let Some(size) = block_sizes[index].filter(|size| *size > 0) {
                            block.block_size = size;
                        }
                        block.tier_masks.insert(
                            tier,
                            effective_component_mask(masks[index], next.spec.components),
                        );
                        StoredPlacement {
                            version: RECORD_VERSION,
                            worker_generation: next.generation.clone(),
                            block_size: block.block_size.max(next.default_block_size),
                            cache_spec: next.spec,
                            tier_masks: block
                                .tier_masks
                                .iter()
                                .map(|(tier, mask)| (*tier, *mask))
                                .collect(),
                        }
                        .encode()?
                    };
                    writes.insert(path, Some(encoded));
                }
            }
            Action::Revoke { tier, hashes } => {
                for hash in hashes {
                    let Some(mut block) = next.blocks.remove(&hash) else {
                        continue;
                    };
                    block.tier_masks.remove(&tier);
                    if block.tier_masks.is_empty() {
                        writes.insert(block.path, None);
                    } else {
                        let path = block.path.clone();
                        let encoded = next.value(&block).encode()?;
                        next.blocks.insert(hash, block);
                        writes.insert(path, Some(encoded));
                    }
                }
            }
            Action::ClearAll => {
                for block in next.blocks.values() {
                    writes.insert(block.path.clone(), None);
                }
                next.blocks.clear();
            }
        }
    }
    if writes.is_empty() {
        *state = next;
        return Ok(());
    }
    let mut pipeline = redis::pipe();
    pipeline.atomic();
    for (path, value) in writes {
        match value {
            Some(value) => {
                pipeline
                    .cmd("RSET")
                    .arg(key)
                    .arg(path)
                    .arg(field.as_bytes())
                    .arg(value)
                    .ignore();
            }
            None => {
                pipeline
                    .cmd("RDEL")
                    .arg(key)
                    .arg(path)
                    .arg(field.as_bytes())
                    .ignore();
            }
        }
    }
    pipeline.query_async::<()>(connection).await?;
    *state = next;
    Ok(())
}

fn map_bridge_decode(error: BridgeError) -> ValkeyRadixError {
    ValkeyRadixError::Decode(error.to_string())
}

struct LiveFrame {
    seq: u64,
    epoch: Option<String>,
    barrier_id: Option<String>,
    payload: Vec<u8>,
}

fn parse_live_message(frames: &[bytes::Bytes]) -> Result<LiveFrame, ValkeyRadixError> {
    if frames.len() != 3 {
        return Err(ValkeyRadixError::Decode(format!(
            "expected 3 recovery frames, got {}",
            frames.len()
        )));
    }
    let seq = u64::from_be_bytes(
        frames[1]
            .as_ref()
            .try_into()
            .map_err(|_| ValkeyRadixError::Decode("sequence must be 8 bytes".into()))?,
    );
    Ok(LiveFrame {
        seq,
        epoch: topic_metadata(&frames[0], EPOCH_MARKER),
        barrier_id: topic_metadata(&frames[0], BARRIER_MARKER),
        payload: frames[2].to_vec(),
    })
}

fn topic_metadata(topic: &[u8], marker: &[u8]) -> Option<String> {
    let start = topic
        .windows(marker.len())
        .position(|part| part == marker)?
        + marker.len();
    let tail = &topic[start..];
    let end = tail
        .iter()
        .position(|byte| *byte == 0)
        .unwrap_or(tail.len());
    (end > 0)
        .then(|| std::str::from_utf8(&tail[..end]).ok().map(str::to_owned))
        .flatten()
}

#[derive(Deserialize)]
struct ServerInfo {
    kv_events: Option<ServerInfoKvEvents>,
}

#[derive(Deserialize)]
struct ServerInfoKvEvents {
    worker_generation: String,
}

async fn fetch_worker_generation(worker_address: &str) -> Result<String, ValkeyRadixError> {
    let url = format!("{}/server_info", worker_address.trim_end_matches('/'));
    let info = reqwest::Client::new()
        .get(url)
        .send()
        .await
        .map_err(|error| ValkeyRadixError::Http(error.to_string()))?
        .error_for_status()
        .map_err(|error| ValkeyRadixError::Http(error.to_string()))?
        .json::<ServerInfo>()
        .await
        .map_err(|error| ValkeyRadixError::Http(error.to_string()))?;
    let generation = info
        .kv_events
        .map(|events| events.worker_generation)
        .unwrap_or_default();
    if generation.is_empty() {
        return Err(ValkeyRadixError::Http(
            "Worker has no advertised generation".into(),
        ));
    }
    Ok(generation)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pb::TierType;
    use crate::snapshot::{SnapshotCacheSpec, SnapshotPlacement};

    fn full_spec() -> SnapshotCacheSpec {
        SnapshotCacheSpec {
            version: 1,
            components: crate::COMPONENT_FULL,
            swa_window_tokens: 0,
            full_tier_mask: 1 << TierType::TierHbm as i32,
            swa_tier_mask: 0,
            mamba_tier_mask: 0,
        }
    }

    #[test]
    fn hash_path_is_fixed_width_big_endian() {
        assert_eq!(
            encode_hash_path(&[1, -1]),
            [1_i64.to_be_bytes(), (-1_i64).to_be_bytes()].concat()
        );
    }

    #[test]
    fn snapshot_builds_complete_parent_paths() {
        let worker = BridgeWorkerConfig {
            namespace: "ns".into(),
            worker_id: "worker".into(),
            worker_address: "http://worker".into(),
            event_endpoint: "tcp://worker:1".into(),
            snapshot_endpoint: "tcp://worker:2".into(),
            snapshot_protocol_version: 2,
            replay_endpoint: None,
            event_topic: String::new(),
            dp_rank: 0,
            hash_schema_version: 1,
            page_size: 1,
            is_bigram: false,
            model: "model".into(),
        };
        let snapshot = PlacementSnapshot {
            header: crate::snapshot::SnapshotHeader {
                version: 2,
                epoch: "epoch".into(),
                replica_rank: 0,
                resume_seq: 1,
                barrier_seq: 0,
                barrier_id: "barrier".into(),
                record_count: 2,
                metadata: Some(SnapshotMetadata {
                    namespace: "ns".into(),
                    model: "model".into(),
                    worker_id: "worker".into(),
                    worker_generation: "generation".into(),
                    hash_schema_version: 1,
                    page_size: 1,
                    is_bigram: false,
                    cache_spec: full_spec(),
                }),
            },
            blocks: Vec::new(),
            placements: vec![
                SnapshotPlacement {
                    parent_block_hash: None,
                    block_hash: 10,
                    tier: TierType::TierHbm as i32,
                    component_mask: crate::COMPONENT_FULL,
                    block_size: 1,
                },
                SnapshotPlacement {
                    parent_block_hash: Some(10),
                    block_hash: 20,
                    tier: TierType::TierHbm as i32,
                    component_mask: crate::COMPONENT_FULL,
                    block_size: 1,
                },
            ],
        };
        let state = build_snapshot_state(&worker, &snapshot).unwrap();
        assert_eq!(state.blocks[&10].path, encode_hash_path(&[10]));
        assert_eq!(state.blocks[&20].path, encode_hash_path(&[10, 20]));
    }

    #[test]
    fn response_returns_generation_fenced_worker_prefixes() {
        let spec = StoredCacheSpec::from(&full_spec());
        let value = |generation: &str| {
            Value::BulkString(
                StoredPlacement {
                    version: RECORD_VERSION,
                    worker_generation: generation.into(),
                    block_size: 1,
                    cache_spec: spec,
                    tier_masks: vec![(TierType::TierHbm as i32, crate::COMPONENT_FULL)],
                }
                .encode()
                .unwrap(),
            )
        };
        let response = Value::Array(vec![
            Value::Array(vec![
                Value::Int(8),
                Value::Array(vec![value("g1"), Value::Nil]),
            ]),
            Value::Array(vec![
                Value::Int(16),
                Value::Array(vec![value("g1"), value("g2")]),
            ]),
        ]);
        let outcome = decode_prefix_response(response, 2, &["w1".into(), "w2".into()]).unwrap();
        let PrefixOutcome::Matched { matches, .. } = outcome else {
            panic!("expected matches")
        };
        assert_eq!(matches[0].address, "w1");
        assert_eq!(matches[0].matched_prefix_blocks, 2);
        assert_eq!(matches[0].worker_generation, "g1");
    }
}
