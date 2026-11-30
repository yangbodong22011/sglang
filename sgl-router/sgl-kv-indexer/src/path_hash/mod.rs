// SPDX-FileCopyrightText: Copyright (c) 2026 The SGLang Authors
// SPDX-License-Identifier: Apache-2.0

//! Centralized placement metadata. Each path contains at most eight BE64 page
//! hashes. Per-page worker/tier fields preserve single-page matching and eviction.
//! Parent links, unresolved reports and reverse ownership also live in Valkey.

use std::collections::{BTreeMap, HashMap, HashSet};

use prost::Message;
use redis::aio::ConnectionManager;
use serde_json::{json, Value};
use tonic::Status;

use crate::pb::*;
use crate::{BlockComponents, KvIndexerBackend, WorkerPrefixInput};

const APPLY: &str = include_str!("apply.lua");
const READ: &str = include_str!("read.lua");

pub struct PathHashKvIndexerBackend {
    connection: ConnectionManager,
    prefix: String,
}

fn hex(hash: i64) -> String {
    format!("{:016x}", hash as u64)
}

fn unavailable(error: redis::RedisError) -> Status {
    if error.kind() == redis::ErrorKind::ResponseError {
        Status::failed_precondition(error.to_string())
    } else {
        Status::unavailable(format!("Valkey placement index: {error}"))
    }
}

impl PathHashKvIndexerBackend {
    /// The namespace must be dedicated to one model/cache hash domain. All keys
    /// share a hash tag so a namespace stays together when data is partitioned.
    pub async fn connect(url: &str, namespace: &str) -> Result<Self, Status> {
        if namespace.is_empty() || namespace.contains(['{', '}']) {
            return Err(Status::invalid_argument("invalid Path Hash namespace"));
        }
        let client = redis::Client::open(url).map_err(unavailable)?;
        let mut connection = ConnectionManager::new(client).await.map_err(unavailable)?;
        let commands: Vec<redis::Value> = redis::cmd("COMMAND")
            .arg("INFO")
            .arg("PHSET")
            .arg("PHPREFIXES")
            .arg("PHGETALL")
            .arg("PHDEL")
            .query_async(&mut connection)
            .await
            .map_err(unavailable)?;
        if commands.iter().any(|v| matches!(v, redis::Value::Nil)) {
            return Err(Status::failed_precondition(
                "Valkey must support Path Hash commands",
            ));
        }
        Ok(Self {
            connection,
            prefix: format!("sglr:{{{namespace}}}"),
        })
    }

    fn key(&self, suffix: &str) -> String {
        format!("{}:{suffix}", self.prefix)
    }

    async fn read(&self, hashes: &[i64], mode: &str) -> Result<Value, Status> {
        let mut connection = self.connection.clone();
        let wire: Vec<_> = hashes.iter().copied().map(hex).collect();
        let text: String = redis::cmd(if mode == "hit" { "EVAL" } else { "EVAL_RO" })
            .arg(READ)
            .arg(4)
            .arg(self.key("nodes"))
            .arg(self.key("workers"))
            .arg(self.key("blocks"))
            .arg(self.key("hits"))
            .arg(mode)
            .arg(serde_json::to_string(&wire).unwrap())
            .query_async(&mut connection)
            .await
            .map_err(unavailable)?;
        serde_json::from_str(&text).map_err(|e| Status::data_loss(e.to_string()))
    }

    fn inputs(&self, data: Value, length: usize) -> Result<Vec<WorkerPrefixInput>, Status> {
        let mut workers = HashMap::new();
        if let Some(meta) = data["workers"].as_object() {
            for (id, raw) in meta {
                let (address, spec): (String, String) = serde_json::from_value(raw.clone())
                    .map_err(|e| Status::data_loss(e.to_string()))?;
                let spec: Vec<u8> =
                    serde_json::from_str(&spec).map_err(|e| Status::data_loss(e.to_string()))?;
                let spec = if spec.is_empty() {
                    None
                } else {
                    Some(
                        WorkerCacheSpec::decode(spec.as_slice())
                            .map_err(|e| Status::data_loss(e.to_string()))?,
                    )
                };
                workers.insert(
                    id.clone(),
                    WorkerPrefixInput {
                        worker_id: id.clone(),
                        address,
                        spec,
                        blocks: vec![None; length],
                    },
                );
            }
        }
        // Lua's JSON encoder emits {} for an empty table.
        if let Some(rows) = data["rows"].as_array() {
            for row in rows {
                let (position, worker, tier, mask, size): (usize, String, i32, u32, u32) =
                    serde_json::from_value(row.clone())
                        .map_err(|e| Status::data_loss(e.to_string()))?;
                let input = workers
                    .get_mut(&worker)
                    .ok_or_else(|| Status::data_loss("missing worker"))?;
                let block = input
                    .blocks
                    .get_mut(position.wrapping_sub(1))
                    .ok_or_else(|| Status::data_loss("invalid page position"))?
                    .get_or_insert_with(|| BlockComponents {
                        token_count: size,
                        tier_masks: Vec::new(),
                    });
                block.tier_masks.push((tier, mask));
            }
        }
        Ok(workers.into_values().collect())
    }
}

#[tonic::async_trait]
impl KvIndexerBackend for PathHashKvIndexerBackend {
    async fn apply_external_kv_batch(
        &self,
        request: ApplyExternalKvBatchRequest,
    ) -> Result<ApplyExternalKvBatchResponse, Status> {
        crate::service::validate_worker_id(&request.worker_id)?;
        crate::service::validate_actions(&request.actions)?;
        let actions: Vec<_> = request
            .actions
            .iter()
            .map(|a| {
                json!({
                    "kind": a.r#type, "tier": a.tier,
                    "parent": a.parent_block_hash.map(hex).unwrap_or_default(),
                    "hashes": a.hashes.iter().copied().map(hex).collect::<Vec<_>>(),
                    "masks": a.component_masks, "sizes": a.block_sizes,
                })
            })
            .collect();
        let spec = request
            .cache_spec
            .map(|s| s.encode_to_vec())
            .unwrap_or_default();
        let body = json!({"worker":request.worker_id,"address":request.worker_address,"spec":serde_json::to_string(&spec).unwrap(),"actions":actions});
        let mut connection = self.connection.clone();
        let mut command = redis::cmd("EVAL");
        command
            .arg(APPLY)
            .arg(6)
            .arg(self.key("nodes"))
            .arg(self.key("workers"))
            .arg(self.key("blocks"));
        // JSON quoting makes worker identity unambiguous, including delimiters.
        for tier in 1..=3 {
            command.arg(self.key(&format!(
                "holdings:{}:{tier}",
                serde_json::to_string(&request.worker_id).unwrap()
            )));
        }
        command
            .arg(body.to_string())
            .query_async::<i64>(&mut connection)
            .await
            .map_err(unavailable)?;
        Ok(ApplyExternalKvBatchResponse {})
    }

    async fn collect_worker_prefix_inputs(
        &self,
        hashes: &[i64],
    ) -> Result<Vec<WorkerPrefixInput>, Status> {
        self.inputs(self.read(hashes, "prefix").await?, hashes.len())
    }

    async fn match_external_kv(
        &self,
        request: MatchExternalKvRequest,
    ) -> Result<MatchExternalKvResponse, Status> {
        let mut seen = HashSet::new();
        let hashes: Vec<_> = request
            .hashes
            .into_iter()
            .filter(|h| seen.insert(*h))
            .collect();
        let data = self
            .read(&hashes, if request.count_as_hit { "hit" } else { "exact" })
            .await?;
        let inputs = self.inputs(data, hashes.len())?;
        let mut matches = Vec::new();
        for input in inputs {
            let mut tiers = BTreeMap::<i32, TierHashes>::new();
            for (hash, block) in hashes.iter().zip(input.blocks) {
                if let Some(block) = block {
                    for (tier, mask) in block.tier_masks {
                        let output = tiers.entry(tier).or_insert_with(|| TierHashes {
                            tier,
                            ..Default::default()
                        });
                        output.hashes.push(*hash);
                        output.component_masks.push(mask);
                        output.block_sizes.push(block.token_count);
                    }
                }
            }
            matches.push(ExternalKvNodeMatch {
                worker_id: input.worker_id,
                address: input.address,
                hashes_by_tier: tiers.into_values().collect(),
            });
        }
        matches.sort_by(|a, b| a.worker_id.cmp(&b.worker_id));
        Ok(MatchExternalKvResponse { matches })
    }

    async fn get_external_kv_hit_counts(
        &self,
        request: GetExternalKvHitCountsRequest,
    ) -> Result<GetExternalKvHitCountsResponse, Status> {
        if request.hashes.is_empty() {
            return Ok(GetExternalKvHitCountsResponse::default());
        }
        let mut seen = HashSet::new();
        let hashes: Vec<_> = request
            .hashes
            .into_iter()
            .filter(|h| seen.insert(*h))
            .collect();
        let mut connection = self.connection.clone();
        let values: Vec<Option<u64>> = redis::cmd("HMGET")
            .arg(self.key("hits"))
            .arg(hashes.iter().copied().map(hex).collect::<Vec<_>>())
            .query_async(&mut connection)
            .await
            .map_err(unavailable)?;
        Ok(GetExternalKvHitCountsResponse {
            entries: hashes
                .into_iter()
                .zip(values)
                .map(|(hash, count)| HitCountEntry {
                    hash,
                    hit_count_total: count.unwrap_or(0),
                })
                .collect(),
        })
    }
}

#[cfg(test)]
mod tests;
