// SPDX-FileCopyrightText: Copyright (c) 2026 The SGLang Authors
// SPDX-License-Identifier: Apache-2.0

//! Contract test against a Valkey build containing the Radix Tree RFC commands.
//!
//! Set `VALKEY_RADIX_TEST_URL` to execute it. A stock Valkey server does not
//! expose `RSET`/`RPREFIXES`, so an absent variable intentionally skips the
//! external dependency while keeping the test in the normal test suite.

use std::time::{Duration, SystemTime};

use redis::AsyncCommands;
use serde::Serialize;
use sgl_kv_indexer::{
    PrefixIndex, PrefixOutcome, ValkeyRadixConfig, ValkeyRadixPrefixIndex, COMPONENT_FULL,
};

#[derive(Serialize)]
struct CacheSpec {
    version: u32,
    components: u32,
    swa_window_tokens: u32,
    full_tier_mask: u32,
    swa_tier_mask: u32,
    mamba_tier_mask: u32,
}

#[derive(Serialize)]
struct Placement<'a> {
    version: u8,
    worker_generation: &'a str,
    block_size: u32,
    cache_spec: CacheSpec,
    tier_masks: Vec<(i32, u32)>,
}

fn path(hashes: &[i64]) -> Vec<u8> {
    hashes.iter().flat_map(|hash| hash.to_be_bytes()).collect()
}

fn placement(generation: &str) -> Vec<u8> {
    rmp_serde::to_vec(&Placement {
        version: 1,
        worker_generation: generation,
        block_size: 1,
        cache_spec: CacheSpec {
            version: 1,
            components: COMPONENT_FULL,
            swa_window_tokens: 0,
            full_tier_mask: 1 << 1,
            swa_tier_mask: 0,
            mamba_tier_mask: 0,
        },
        tier_masks: vec![(1, COMPONENT_FULL)],
    })
    .unwrap()
}

#[tokio::test]
async fn router_adapter_queries_binary_paths_and_selected_worker_fields() {
    let Ok(url) = std::env::var("VALKEY_RADIX_TEST_URL") else {
        eprintln!("skipped: set VALKEY_RADIX_TEST_URL to a Radix-enabled Valkey");
        return;
    };
    let suffix = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let key = format!("test:radix:{{{suffix}}}");
    let worker_a = "http://worker-a:30000";
    let worker_b = "http://worker-b:30000";
    let client = redis::Client::open(url.as_str()).unwrap();
    let mut connection = redis::aio::ConnectionManager::new(client).await.unwrap();

    redis::cmd("RSET")
        .arg(&key)
        .arg(path(&[11]))
        .arg(worker_a)
        .arg(placement("generation-a"))
        .query_async::<()>(&mut connection)
        .await
        .unwrap();
    redis::cmd("RSET")
        .arg(&key)
        .arg(path(&[11, 22]))
        .arg(worker_a)
        .arg(placement("generation-a"))
        .query_async::<()>(&mut connection)
        .await
        .unwrap();
    redis::cmd("RSET")
        .arg(&key)
        .arg(path(&[11]))
        .arg(worker_b)
        .arg(placement("generation-b"))
        .query_async::<()>(&mut connection)
        .await
        .unwrap();

    let provider = ValkeyRadixPrefixIndex::connect(ValkeyRadixConfig {
        url: url.clone(),
        key: key.as_bytes().to_vec(),
        query_deadline: Duration::from_secs(1),
        max_inflight: 4,
    })
    .await
    .unwrap();
    let PrefixOutcome::Matched {
        matches,
        best_prefix_blocks,
    } = provider
        .match_prefix_for_workers(
            vec![11, 22, 33],
            vec![worker_a.to_owned(), worker_b.to_owned()],
        )
        .await
        .unwrap()
    else {
        panic!("expected a prefix match")
    };
    assert_eq!(best_prefix_blocks, 2);
    assert_eq!(matches.len(), 2);
    assert_eq!(matches[0].address, worker_a);
    assert_eq!(matches[0].matched_prefix_blocks, 2);
    assert_eq!(matches[0].worker_generation, "generation-a");
    assert_eq!(matches[1].address, worker_b);
    assert_eq!(matches[1].matched_prefix_blocks, 1);

    let _: usize = connection.del(&key).await.unwrap();
}
