//! Controlled storage/query comparison using the actual PR backend and actual
//! Path Hash writer/client. Run against dedicated, empty experiment databases.
use sgl_kv_indexer::{
    legacy_client::LegacyPrefixIndex,
    path_hash::{PathHashIndex, PathHashWriter},
    pb::{ApplyExternalKvBatchRequest, ExternalKvAction},
    PrefixIndex, PrefixIndexConfig, PrefixOutcome,
};
use std::time::{Duration, Instant};

#[derive(Clone, PartialEq, prost::Message)]
struct OldAction {
    #[prost(int32, tag = "1")]
    kind: i32,
    #[prost(int32, tag = "2")]
    tier: i32,
    #[prost(string, repeated, tag = "3")]
    hashes: Vec<String>,
}
#[derive(Clone, PartialEq, prost::Message)]
struct OldApply {
    #[prost(string, tag = "1")]
    worker: String,
    #[prost(uint64, tag = "2")]
    seq: u64,
    #[prost(message, repeated, tag = "3")]
    actions: Vec<OldAction>,
    #[prost(string, tag = "4")]
    address: String,
    #[prost(string, tag = "5")]
    incarnation: String,
}
#[derive(Clone, PartialEq, prost::Message)]
struct OldReply {
    #[prost(uint64, tag = "1")]
    seq: u64,
    #[prost(bool, tag = "2")]
    duplicate: bool,
    #[prost(bool, tag = "3")]
    has_seq: bool,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let args: Vec<String> = std::env::args().collect();
    let mode = &args[1];
    let blocks: usize = args[2].parse()?;
    let workers: usize = args[3].parse()?;
    let iterations: usize = args[4].parse()?;
    let mut state = 0x123456789abcdef0u64;
    let hashes: Vec<i64> = (0..blocks)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as i64
        })
        .collect();
    let mut writers = Vec::new();
    let started = Instant::now();
    for w in 0..workers {
        let worker = format!("bench-{w}");
        let address = format!("http://bench-{w}:31000");
        if mode == "redis" {
            let channel = tonic::transport::Endpoint::from_static("http://127.0.0.1:50051")
                .connect()
                .await?;
            let mut grpc = tonic::client::Grpc::new(channel);
            grpc.ready().await?;
            let response: tonic::Response<OldReply> = grpc
                .unary(
                    tonic::Request::new(OldApply {
                        worker,
                        address,
                        seq: 1,
                        incarnation: "benchmark".into(),
                        actions: vec![OldAction {
                            kind: 1,
                            tier: 1,
                            hashes: hashes.iter().map(ToString::to_string).collect(),
                        }],
                    }),
                    tonic::codegen::http::uri::PathAndQuery::from_static(
                        "/kv_indexer.v1.KVIndexer/ApplyExternalKvBatch",
                    ),
                    tonic_prost::ProstCodec::default(),
                )
                .await?;
            assert!(!response.into_inner().duplicate);
        } else {
            let mut writer =
                PathHashWriter::connect("redis://127.0.0.1:6399", worker.clone()).await?;
            writer
                .apply(ApplyExternalKvBatchRequest {
                    worker_id: worker,
                    worker_address: address,
                    seq: 1,
                    cache_spec: None,
                    actions: vec![ExternalKvAction {
                        r#type: 1,
                        tier: 1,
                        hashes: hashes.clone(),
                        component_masks: vec![],
                        block_sizes: vec![],
                        parent_block_hash: None,
                    }],
                })
                .await?;
            writer.heartbeat().await?;
            writers.push(writer);
        }
    }
    let insert_ms = started.elapsed().as_secs_f64() * 1000.;
    let endpoint = if mode == "redis" {
        "legacy+http://127.0.0.1:50051"
    } else {
        "redis://127.0.0.1:6399"
    };
    let config = PrefixIndexConfig {
        endpoint: endpoint.into(),
        query_deadline: Duration::from_secs(10),
        max_inflight: 32,
    };
    let index: Box<dyn PrefixIndex> = if mode == "redis" {
        Box::new(LegacyPrefixIndex::new(config)?)
    } else {
        Box::new(PathHashIndex::new(config)?)
    };
    let mut timings = Vec::new();
    let mut renewed = Instant::now();
    for i in 0..iterations + 10 {
        if renewed.elapsed() > Duration::from_millis(500) {
            for writer in &mut writers {
                writer.heartbeat().await?;
            }
            renewed = Instant::now();
        }
        let start = Instant::now();
        let result = index.match_prefix(hashes.clone()).await?;
        let us = start.elapsed().as_secs_f64() * 1e6;
        match result {
            PrefixOutcome::Matched {
                best_prefix_blocks,
                matches,
            } => {
                assert_eq!(best_prefix_blocks as usize, blocks);
                assert_eq!(matches.len(), workers);
            }
            _ => panic!("missing prefix"),
        }
        if i >= 10 {
            timings.push(us);
        }
    }
    timings.sort_by(f64::total_cmp);
    let avg = timings.iter().sum::<f64>() / timings.len() as f64;
    println!("{{\"mode\":\"{mode}\",\"blocks\":{blocks},\"workers\":{workers},\"iterations\":{iterations},\"insert_ms\":{insert_ms},\"query_us_mean\":{avg},\"query_us_p50\":{},\"query_us_p95\":{},\"query_us_p99\":{}}}",
        timings[timings.len()/2],timings[timings.len()*95/100],timings[timings.len()*99/100]);
    Ok(())
}
