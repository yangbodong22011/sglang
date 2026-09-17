//! Query adapter for the unmodified PR #32662 wire contract. That PR exposes
//! placement lookup only; the Router computes contiguous HBM/DRAM prefixes.
use crate::{PrefixIndex, PrefixIndexConfig, PrefixIndexError, PrefixMatch, PrefixOutcome};
use std::{collections::HashSet, time::Duration};
use tokio::sync::Semaphore;
use tonic::transport::{Channel, Endpoint};

#[derive(Clone, PartialEq, prost::Message)]
struct Query {
    #[prost(string, repeated, tag = "1")]
    hashes: Vec<String>,
    #[prost(bool, tag = "2")]
    count_as_hit: bool,
}
#[derive(Clone, PartialEq, prost::Message)]
struct Tier {
    #[prost(int32, tag = "1")]
    tier: i32,
    #[prost(string, repeated, tag = "2")]
    hashes: Vec<String>,
}
#[derive(Clone, PartialEq, prost::Message)]
struct Node {
    #[prost(string, tag = "1")]
    worker_id: String,
    #[prost(string, tag = "2")]
    address: String,
    #[prost(message, repeated, tag = "3")]
    hashes_by_tier: Vec<Tier>,
}
#[derive(Clone, PartialEq, prost::Message)]
struct Reply {
    #[prost(message, repeated, tag = "1")]
    matches: Vec<Node>,
}

pub struct LegacyPrefixIndex {
    channel: Channel,
    deadline: Duration,
    admission: Semaphore,
}
impl LegacyPrefixIndex {
    pub fn new(config: PrefixIndexConfig) -> Result<Self, tonic::transport::Error> {
        let endpoint = config
            .endpoint
            .strip_prefix("legacy+")
            .unwrap_or(&config.endpoint);
        Ok(Self {
            channel: Endpoint::from_shared(endpoint.to_owned())?.connect_lazy(),
            deadline: config.query_deadline,
            admission: Semaphore::new(config.max_inflight),
        })
    }
}
#[tonic::async_trait]
impl PrefixIndex for LegacyPrefixIndex {
    async fn match_prefix(&self, hashes: Vec<i64>) -> Result<PrefixOutcome, PrefixIndexError> {
        if hashes.is_empty() {
            return Ok(PrefixOutcome::Empty);
        }
        // The original RPC rejects >16384 hashes; do not change its behavior.
        if hashes.len() > 16_384 {
            return Err(PrefixIndexError::QueryTooLarge);
        }
        let _permit = self
            .admission
            .try_acquire()
            .map_err(|_| PrefixIndexError::Overloaded)?;
        let operation = async {
            let mut grpc = tonic::client::Grpc::new(self.channel.clone());
            grpc.ready()
                .await
                .map_err(|_| PrefixIndexError::Unreachable)?;
            let hashes: Vec<String> = hashes.iter().map(ToString::to_string).collect();
            let mut request = tonic::Request::new(Query {
                hashes: hashes.clone(),
                count_as_hit: false,
            });
            request.set_timeout(self.deadline);
            let response: tonic::Response<Reply> = grpc
                .unary(
                    request,
                    tonic::codegen::http::uri::PathAndQuery::from_static(
                        "/kv_indexer.v1.KVIndexer/MatchExternalKv",
                    ),
                    tonic_prost::ProstCodec::default(),
                )
                .await
                .map_err(|s| match s.code() {
                    tonic::Code::Unavailable => PrefixIndexError::Unreachable,
                    tonic::Code::DeadlineExceeded | tonic::Code::Cancelled => {
                        PrefixIndexError::Timeout
                    }
                    tonic::Code::ResourceExhausted => PrefixIndexError::Overloaded,
                    code => PrefixIndexError::Rejected(code),
                })?;
            let mut matches = Vec::new();
            for node in response.into_inner().matches {
                if node.address.is_empty() {
                    continue;
                }
                let held: HashSet<String> = node
                    .hashes_by_tier
                    .into_iter()
                    .filter(|t| t.tier == 1 || t.tier == 2)
                    .flat_map(|t| t.hashes)
                    .collect();
                let count = hashes.iter().take_while(|h| held.contains(*h)).count() as u32;
                if count > 0 {
                    matches.push(PrefixMatch {
                        address: node.address,
                        worker_id: node.worker_id,
                        matched_prefix_blocks: count,
                    });
                }
            }
            matches.sort_by_key(|m| std::cmp::Reverse(m.matched_prefix_blocks));
            Ok(match matches.first() {
                None => PrefixOutcome::Empty,
                Some(best) => PrefixOutcome::Matched {
                    best_prefix_blocks: best.matched_prefix_blocks,
                    matches,
                },
            })
        };
        tokio::time::timeout(self.deadline, operation)
            .await
            .map_err(|_| PrefixIndexError::Timeout)?
    }
}
