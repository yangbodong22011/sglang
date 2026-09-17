//! Valkey 9.2 Path Hash placement transport. Paths contain cumulative i64 block
//! hashes in network byte order. Payloads retain the upstream component rules.
use crate::service::{compute_prefix_response, BlockComponents, WorkerPrefixInput};
use crate::{pb::*, PrefixIndex, PrefixIndexConfig, PrefixIndexError, PrefixMatch, PrefixOutcome};
use prost::Message;
use redis::aio::ConnectionManager;
use std::{
    collections::{BTreeMap, HashMap},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{OnceCell, Semaphore};

pub type Error = Box<dyn std::error::Error + Send + Sync>;
type PrefixRows = Vec<(usize, Vec<(String, Vec<u8>)>)>;
const LEASE_MS: u64 = 5_000;
pub fn key() -> String {
    std::env::var("VALKEY_PATHHASH_KEY").unwrap_or_else(|_| "sglang:pathhash".into())
}
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}
pub fn encode_path(hashes: &[i64]) -> Vec<u8> {
    hashes.iter().flat_map(|h| h.to_be_bytes()).collect()
}

#[derive(Clone, PartialEq, Message)]
struct TierMask {
    #[prost(int32, tag = "1")]
    tier: i32,
    #[prost(uint32, tag = "2")]
    mask: u32,
}
#[derive(Clone, PartialEq, Message)]
struct Placement {
    #[prost(string, tag = "1")]
    address: String,
    #[prost(uint64, tag = "2")]
    epoch: u64,
    #[prost(uint32, tag = "3")]
    block_size: u32,
    #[prost(message, optional, tag = "4")]
    spec: Option<WorkerCacheSpec>,
    #[prost(message, repeated, tag = "5")]
    tiers: Vec<TierMask>,
    // Root records are live leases, with no tiers or block size.
    #[prost(uint64, tag = "6")]
    live_until_ms: u64,
}

pub struct PathHashIndex {
    client: redis::Client,
    connection: OnceCell<ConnectionManager>,
    key: String,
    deadline: Duration,
    admission: Semaphore,
}
impl PathHashIndex {
    pub fn new(config: PrefixIndexConfig) -> Result<Self, redis::RedisError> {
        Ok(Self {
            client: redis::Client::open(config.endpoint)?,
            connection: OnceCell::new(),
            key: key(),
            deadline: config.query_deadline,
            admission: Semaphore::new(config.max_inflight),
        })
    }
    async fn query(&self, hashes: &[i64]) -> Result<PrefixOutcome, Error> {
        let mut conn = self
            .connection
            .get_or_try_init(|| self.client.get_connection_manager())
            .await?
            .clone();
        let path = encode_path(hashes);
        // Include the root lease in COUNT; COUNT selects the deepest matches.
        // WITHVALUES has alternating field/value arrays under RESP2.
        let rows: PrefixRows = redis::cmd("PHPREFIXES")
            .arg(&self.key)
            .arg(&path)
            .arg("LENGTHS")
            .arg("WITHVALUES")
            .arg("COUNT")
            .arg(hashes.len() + 1)
            .arg("MAXPATHLEN")
            .arg(path.len())
            .query_async(&mut conn)
            .await?;
        let now = now_ms();
        let mut leases = HashMap::new();
        let mut workers: BTreeMap<String, WorkerPrefixInput> = BTreeMap::new();
        for (length, fields) in rows {
            if length % 8 != 0 || length > path.len() {
                return Err("unaligned Path Hash path".into());
            }
            for (worker_id, bytes) in fields {
                let value = Placement::decode(bytes.as_slice())?;
                if length == 0 {
                    if value.live_until_ms > now {
                        leases.insert(worker_id, value.epoch);
                    }
                    continue;
                }
                if leases.get(&worker_id) != Some(&value.epoch) {
                    continue;
                }
                let worker =
                    workers
                        .entry(worker_id.clone())
                        .or_insert_with(|| WorkerPrefixInput {
                            worker_id,
                            address: value.address.clone(),
                            spec: value.spec,
                            blocks: vec![None; hashes.len()],
                        });
                // Reject mixed identity/spec data instead of overclaiming a prefix.
                if worker.address != value.address || worker.spec != value.spec {
                    return Err("inconsistent placement metadata".into());
                }
                worker.blocks[length / 8 - 1] = Some(BlockComponents {
                    token_count: value.block_size,
                    tier_masks: value.tiers.iter().map(|t| (t.tier, t.mask)).collect(),
                });
            }
        }
        let result = compute_prefix_response(
            &workers.into_values().collect::<Vec<_>>(),
            hashes.len() as u32,
        );
        Ok(if result.matches.is_empty() {
            PrefixOutcome::Empty
        } else {
            PrefixOutcome::Matched {
                best_prefix_blocks: result.best_prefix_blocks,
                matches: result
                    .matches
                    .into_iter()
                    .map(|m| PrefixMatch {
                        address: m.worker_address,
                        worker_id: m.worker_id,
                        matched_prefix_blocks: m.matched_prefix_blocks,
                    })
                    .collect(),
            }
        })
    }
}
#[tonic::async_trait]
impl PrefixIndex for PathHashIndex {
    async fn match_prefix(&self, hashes: Vec<i64>) -> Result<PrefixOutcome, PrefixIndexError> {
        if hashes.is_empty() {
            return Ok(PrefixOutcome::Empty);
        }
        if hashes.len() > 524_000 {
            return Err(PrefixIndexError::QueryTooLarge);
        }
        let _permit = self
            .admission
            .try_acquire()
            .map_err(|_| PrefixIndexError::Overloaded)?;
        tokio::time::timeout(self.deadline, self.query(&hashes))
            .await
            .map_err(|_| PrefixIndexError::Timeout)?
            .map_err(|error| {
                tracing::warn!(%error,"Path Hash query failed");
                PrefixIndexError::Unreachable
            })
    }
}

/// Read-only gRPC serving surface for the persistent comparison deployment.
/// The event Bridge remains the sole ordered writer and owns worker leases.
/// Unsupported diagnostic/write RPCs fail explicitly, never use an in-memory
/// fallback. Router requests therefore always reach the configured Valkey.
#[tonic::async_trait]
impl crate::KvIndexerBackend for PathHashIndex {
    async fn apply_external_kv_batch(
        &self,
        _request: ApplyExternalKvBatchRequest,
    ) -> Result<ApplyExternalKvBatchResponse, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "Path Hash writes are owned by the event Bridge",
        ))
    }

    async fn match_external_kv(
        &self,
        _request: MatchExternalKvRequest,
    ) -> Result<MatchExternalKvResponse, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "use MatchExternalKvPrefix for ordered Path Hash queries",
        ))
    }

    async fn get_external_kv_hit_counts(
        &self,
        _request: GetExternalKvHitCountsRequest,
    ) -> Result<GetExternalKvHitCountsResponse, tonic::Status> {
        Err(tonic::Status::unimplemented(
            "Path Hash hit counters are not implemented",
        ))
    }

    async fn match_external_kv_prefix(
        &self,
        mut request: MatchExternalKvPrefixRequest,
    ) -> Result<MatchExternalKvPrefixResponse, tonic::Status> {
        if request.max_blocks != 0 {
            request.hashes.truncate(request.max_blocks as usize);
        }
        let blocks_read = request.hashes.len() as u32;
        let outcome = self
            .match_prefix(request.hashes)
            .await
            .map_err(|error| match error {
                PrefixIndexError::Timeout => tonic::Status::deadline_exceeded(error.to_string()),
                PrefixIndexError::Overloaded => {
                    tonic::Status::resource_exhausted(error.to_string())
                }
                PrefixIndexError::QueryTooLarge => {
                    tonic::Status::invalid_argument(error.to_string())
                }
                _ => tonic::Status::unavailable(error.to_string()),
            })?;
        Ok(match outcome {
            PrefixOutcome::Empty => MatchExternalKvPrefixResponse {
                blocks_read,
                ..Default::default()
            },
            PrefixOutcome::Matched {
                matches,
                best_prefix_blocks,
            } => MatchExternalKvPrefixResponse {
                matches: matches
                    .into_iter()
                    .map(|m| ExternalKvPrefixMatch {
                        worker_id: m.worker_id,
                        worker_address: m.address,
                        matched_prefix_blocks: m.matched_prefix_blocks,
                    })
                    .collect(),
                best_prefix_blocks,
                blocks_read,
            },
        })
    }
}

/// A single writer owns each worker field. Retained parent paths allow children
/// to be removed even when the parent's cache placement was already evicted.
pub struct PathHashWriter {
    conn: ConnectionManager,
    key: String,
    worker: String,
    epoch: u64,
    nodes: HashMap<i64, (Vec<u8>, Placement)>,
}

impl PathHashWriter {
    pub async fn connect(url: &str, worker: String) -> Result<Self, Error> {
        let conn = redis::Client::open(url)?.get_connection_manager().await?;
        let mut writer = Self {
            conn,
            key: key(),
            worker,
            epoch: now_ms(),
            nodes: HashMap::new(),
        };
        writer.invalidate().await?;
        // PHSCAN uses an opaque lexicographic cursor. Remove only this worker's
        // fields; other bridges retain independent ownership.
        let mut cursor = "0".to_string();
        loop {
            let (next, paths): (String, Vec<Vec<u8>>) = redis::cmd("PHSCAN")
                .arg(&writer.key)
                .arg(&cursor)
                .arg("COUNT")
                .arg(256)
                .query_async(&mut writer.conn)
                .await?;
            let mut pipe = redis::pipe();
            for path in paths {
                pipe.cmd("PHDEL")
                    .arg(&writer.key)
                    .arg(path)
                    .arg(&writer.worker)
                    .ignore();
            }
            pipe.query_async::<()>(&mut writer.conn).await?;
            if next == "0" {
                break;
            }
            cursor = next;
        }
        Ok(writer)
    }
    pub async fn invalidate(&mut self) -> Result<(), Error> {
        redis::cmd("PHDEL")
            .arg(&self.key)
            .arg(b"" as &[u8])
            .arg(&self.worker)
            .query_async::<i64>(&mut self.conn)
            .await?;
        Ok(())
    }
    pub async fn heartbeat(&mut self) -> Result<(), Error> {
        let lease = Placement {
            epoch: self.epoch,
            live_until_ms: now_ms() + LEASE_MS,
            ..Default::default()
        };
        redis::cmd("PHSET")
            .arg(&self.key)
            .arg(b"" as &[u8])
            .arg("FIELDS")
            .arg(1)
            .arg(&self.worker)
            .arg(lease.encode_to_vec())
            .query_async::<String>(&mut self.conn)
            .await?;
        Ok(())
    }
    pub async fn apply(&mut self, request: ApplyExternalKvBatchRequest) -> Result<(), Error> {
        let mut updates: BTreeMap<Vec<u8>, Option<Placement>> = BTreeMap::new();
        for action in request.actions {
            match ExternalKvActionType::try_from(action.r#type)? {
                ExternalKvActionType::ActionReport => {
                    let mut path = match action.parent_block_hash {
                        None => Vec::new(),
                        Some(parent) => self
                            .nodes
                            .get(&parent)
                            .ok_or("missing parent; worker must be flushed to resync")?
                            .0
                            .clone(),
                    };
                    for (i, hash) in action.hashes.into_iter().enumerate() {
                        path.extend_from_slice(&hash.to_be_bytes());
                        let (_, value) = self.nodes.entry(hash).or_insert_with(|| {
                            (
                                path.clone(),
                                Placement {
                                    address: request.worker_address.clone(),
                                    epoch: self.epoch,
                                    spec: request.cache_spec,
                                    ..Default::default()
                                },
                            )
                        });
                        value.block_size = action.block_sizes.get(i).copied().unwrap_or_default();
                        value.tiers.retain(|t| t.tier != action.tier);
                        value.tiers.push(TierMask {
                            tier: action.tier,
                            mask: action.component_masks.get(i).copied().unwrap_or_default(),
                        });
                        updates.insert(path.clone(), Some(value.clone()));
                    }
                }
                ExternalKvActionType::ActionRevoke => {
                    for hash in action.hashes {
                        if let Some((path, value)) = self.nodes.get_mut(&hash) {
                            value.tiers.retain(|t| t.tier != action.tier);
                            updates.insert(
                                path.clone(),
                                (!value.tiers.is_empty()).then(|| value.clone()),
                            );
                        }
                    }
                }
                ExternalKvActionType::ActionClearAllAtTier => {
                    for (path, value) in self.nodes.values_mut() {
                        value.tiers.retain(|t| t.tier != action.tier);
                        updates.insert(
                            path.clone(),
                            (!value.tiers.is_empty()).then(|| value.clone()),
                        );
                    }
                }
                ExternalKvActionType::ActionUnknown => return Err("unknown action".into()),
            }
        }
        if updates.is_empty() {
            return Ok(());
        }
        let mut pipe = redis::pipe();
        pipe.atomic();
        let mut sets = redis::cmd("PHMSET");
        sets.arg(&self.key);
        let mut nsets = 0;
        for (path, value) in updates {
            if let Some(value) = value {
                sets.arg(path)
                    .arg("FIELDS")
                    .arg(1)
                    .arg(&self.worker)
                    .arg(value.encode_to_vec());
                nsets += 1;
            } else {
                pipe.cmd("PHDEL")
                    .arg(&self.key)
                    .arg(path)
                    .arg(&self.worker)
                    .ignore();
            }
        }
        if nsets > 0 {
            pipe.add_command(sets).ignore();
        }
        pipe.query_async::<()>(&mut self.conn).await?;
        tracing::debug!(
            seq = request.seq,
            paths = self.nodes.len(),
            "Path Hash batch applied"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn batch(
        worker: &str,
        kind: ExternalKvActionType,
        tier: i32,
        parent: Option<i64>,
        hashes: Vec<i64>,
    ) -> ApplyExternalKvBatchRequest {
        ApplyExternalKvBatchRequest {
            worker_id: worker.into(),
            worker_address: format!("http://{worker}"),
            seq: 1,
            cache_spec: None,
            actions: vec![ExternalKvAction {
                r#type: kind as i32,
                tier,
                hashes,
                parent_block_hash: parent,
                component_masks: vec![],
                block_sizes: vec![],
            }],
        }
    }

    #[tokio::test]
    #[ignore = "requires dedicated VALKEY_TEST_URL server with Path Hash"]
    async fn real_path_hash_contract() {
        let url = std::env::var("VALKEY_TEST_URL").expect("VALKEY_TEST_URL");
        let mut a = PathHashWriter::connect(&url, "contract-a".into())
            .await
            .unwrap();
        let mut b = PathHashWriter::connect(&url, "contract-b".into())
            .await
            .unwrap();
        let index = PathHashIndex::new(PrefixIndexConfig::new(&url)).unwrap();
        let hashes = vec![i64::MIN, 0, i64::MAX];
        a.apply(batch(
            "contract-a",
            ExternalKvActionType::ActionReport,
            1,
            None,
            hashes.clone(),
        ))
        .await
        .unwrap();
        b.apply(batch(
            "contract-b",
            ExternalKvActionType::ActionReport,
            2,
            None,
            hashes[..2].to_vec(),
        ))
        .await
        .unwrap();
        // No lease means no stale positive, even with stored placements.
        assert_eq!(
            index.match_prefix(hashes.clone()).await.unwrap(),
            PrefixOutcome::Empty
        );
        a.heartbeat().await.unwrap();
        b.heartbeat().await.unwrap();
        let PrefixOutcome::Matched {
            matches,
            best_prefix_blocks,
        } = index.match_prefix(hashes.clone()).await.unwrap()
        else {
            panic!("missing match")
        };
        assert_eq!(best_prefix_blocks, 3);
        // The gRPC backend preserves direct-query semantics and max_blocks.
        use crate::KvIndexerBackend;
        let response = index
            .match_external_kv_prefix(MatchExternalKvPrefixRequest {
                hashes: hashes.clone(),
                max_blocks: 0,
            })
            .await
            .unwrap();
        assert_eq!(response.best_prefix_blocks, 3);
        assert_eq!(response.blocks_read, 3);
        assert_eq!(response.matches.len(), 2);
        let capped = index
            .match_external_kv_prefix(MatchExternalKvPrefixRequest {
                hashes: hashes.clone(),
                max_blocks: 1,
            })
            .await
            .unwrap();
        assert_eq!(capped.best_prefix_blocks, 1);
        assert!(capped.matches.iter().all(|m| m.matched_prefix_blocks == 1));
        assert_eq!(capped.blocks_read, 1);
        let empty = index
            .match_external_kv_prefix(MatchExternalKvPrefixRequest::default())
            .await
            .unwrap();
        assert_eq!(empty, MatchExternalKvPrefixResponse::default());
        assert_eq!(
            index
                .apply_external_kv_batch(ApplyExternalKvBatchRequest::default())
                .await
                .unwrap_err()
                .code(),
            tonic::Code::Unimplemented
        );
        assert_eq!(
            matches
                .iter()
                .map(|m| m.matched_prefix_blocks)
                .collect::<Vec<_>>(),
            vec![3, 2]
        );
        // A missing middle block truncates even when the deeper path survives.
        a.apply(batch(
            "contract-a",
            ExternalKvActionType::ActionRevoke,
            1,
            None,
            vec![0],
        ))
        .await
        .unwrap();
        let PrefixOutcome::Matched {
            matches,
            best_prefix_blocks,
        } = index.match_prefix(hashes.clone()).await.unwrap()
        else {
            panic!("missing match")
        };
        assert_eq!(best_prefix_blocks, 2);
        assert_eq!(
            matches
                .iter()
                .find(|m| m.worker_id == "contract-a")
                .unwrap()
                .matched_prefix_blocks,
            1
        );
        b.apply(batch(
            "contract-b",
            ExternalKvActionType::ActionClearAllAtTier,
            2,
            None,
            vec![],
        ))
        .await
        .unwrap();
        a.invalidate().await.unwrap();
        assert_eq!(
            index.match_prefix(hashes.clone()).await.unwrap(),
            PrefixOutcome::Empty
        );
        // Restart removes only this worker's stale fields and does not revive them.
        let mut restarted = PathHashWriter::connect(&url, "contract-a".into())
            .await
            .unwrap();
        restarted.heartbeat().await.unwrap();
        assert_eq!(
            index.match_prefix(hashes).await.unwrap(),
            PrefixOutcome::Empty
        );
        assert!(restarted
            .apply(batch(
                "contract-a",
                ExternalKvActionType::ActionReport,
                1,
                Some(77),
                vec![88]
            ))
            .await
            .is_err());
        restarted.invalidate().await.unwrap();
        b.invalidate().await.unwrap();
    }
}
