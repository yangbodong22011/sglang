// SPDX-FileCopyrightText: Copyright (c) 2026 The SGLang Authors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::{InMemoryKvIndexerBackend, COMPONENT_FULL, COMPONENT_MAMBA};

#[test]
fn signed_hashes_keep_all_bits() {
    assert_eq!(hex(-1), "ffffffffffffffff");
    assert_eq!(hex(i64::MIN), "8000000000000000");
    assert_eq!(hex(0), "0000000000000000");
}

fn action(kind: i32, tier: i32, hashes: &[i64], parent: Option<i64>) -> ExternalKvAction {
    ExternalKvAction {
        r#type: kind,
        tier,
        hashes: hashes.to_vec(),
        parent_block_hash: parent,
        ..Default::default()
    }
}

fn batch(worker: &str, actions: Vec<ExternalKvAction>) -> ApplyExternalKvBatchRequest {
    ApplyExternalKvBatchRequest {
        worker_id: worker.into(),
        worker_address: format!("http://{worker}"),
        actions,
        ..Default::default()
    }
}

async fn compare(
    path: &PathHashKvIndexerBackend,
    memory: &InMemoryKvIndexerBackend,
    hashes: &[i64],
) {
    for n in 1..=hashes.len() {
        let query = MatchExternalKvPrefixRequest {
            hashes: hashes[..n].to_vec(),
            max_blocks: 0,
        };
        let mut a = path.match_external_kv_prefix(query.clone()).await.unwrap();
        let mut b = memory.match_external_kv_prefix(query).await.unwrap();
        a.matches.sort_by(|a, b| a.worker_id.cmp(&b.worker_id));
        b.matches.sort_by(|a, b| a.worker_id.cmp(&b.worker_id));
        assert_eq!(a.matches, b.matches, "prefix length {n}");
        assert_eq!(a.best_prefix_blocks, b.best_prefix_blocks);
    }
}

#[tokio::test]
#[ignore = "requires a dedicated Valkey with Path Hash; set PATH_HASH_TEST_URL"]
async fn valkey_backend_matches_memory_lifecycle() {
    let url = std::env::var("PATH_HASH_TEST_URL").expect("PATH_HASH_TEST_URL");
    let namespace = format!("test-{}", std::process::id());
    let path = PathHashKvIndexerBackend::connect(&url, &namespace)
        .await
        .unwrap();
    let memory = InMemoryKvIndexerBackend::new();
    let chain: Vec<i64> = (-10..10).collect();
    let batches = [
        batch("a", vec![action(1, 1, &chain[9..], Some(chain[8]))]),
        batch("a", vec![action(1, 1, &chain[..9], None)]),
        batch("b", vec![action(1, 2, &chain, None)]),
        batch("a", vec![action(2, 1, &chain[8..9], None)]),
        batch("a", vec![action(1, 2, &chain[8..9], Some(chain[7]))]),
        batch("b", vec![action(3, 2, &[], None)]),
        batch("a", vec![action(2, 2, &chain[8..9], None)]),
        batch("a", vec![action(1, 1, &chain[8..9], Some(chain[7]))]),
    ];
    for req in batches {
        memory.apply_external_kv_batch(req.clone()).await.unwrap();
        path.apply_external_kv_batch(req).await.unwrap();
        compare(&path, &memory, &chain).await;
    }
    // Different metadata for a prefix inside a segment, and an alternate branch.
    let branch = [chain[..11].to_vec(), vec![100, 101, 102]].concat();
    let req = batch("a", vec![action(1, 1, &branch[11..], Some(chain[10]))]);
    memory.apply_external_kv_batch(req.clone()).await.unwrap();
    path.apply_external_kv_batch(req).await.unwrap();
    compare(&path, &memory, &branch).await;

    // Reconnect another backend: it sees all placement without a local tree.
    let second = PathHashKvIndexerBackend::connect(&url, &namespace)
        .await
        .unwrap();
    compare(&second, &memory, &chain).await;
    let mut req = batch("a", vec![action(1, 1, &chain, None)]);
    req.cache_spec = Some(WorkerCacheSpec {
        version: 1,
        components: COMPONENT_FULL | COMPONENT_MAMBA,
        full_tier_mask: 2,
        mamba_tier_mask: 2,
        ..Default::default()
    });
    req.actions[0].component_masks = vec![COMPONENT_FULL; chain.len()];
    req.actions[0].component_masks[10] |= COMPONENT_MAMBA;
    req.actions[0].block_sizes = vec![64; chain.len()];
    memory.apply_external_kv_batch(req.clone()).await.unwrap();
    path.apply_external_kv_batch(req).await.unwrap();
    compare(&second, &memory, &chain).await;

    // SWA residency may have holes outside the trailing window. Compare the
    // shared component rules rather than assuming every component is contiguous.
    let mut req = batch("a", vec![action(1, 1, &chain, None)]);
    req.cache_spec = Some(WorkerCacheSpec {
        version: 1,
        components: COMPONENT_FULL | crate::COMPONENT_SWA,
        swa_window_tokens: 128,
        full_tier_mask: 2,
        swa_tier_mask: 2,
        ..Default::default()
    });
    req.actions[0].component_masks = chain
        .iter()
        .enumerate()
        .map(|(i, _)| COMPONENT_FULL | if i % 5 == 0 { 0 } else { crate::COMPONENT_SWA })
        .collect();
    req.actions[0].block_sizes = vec![64; chain.len()];
    memory.apply_external_kv_batch(req.clone()).await.unwrap();
    path.apply_external_kv_batch(req).await.unwrap();
    compare(&path, &memory, &chain).await;
    let limited = path
        .match_external_kv_prefix(MatchExternalKvPrefixRequest {
            hashes: chain.clone(),
            max_blocks: 9,
        })
        .await
        .unwrap();
    assert!(limited.matches.iter().all(|m| m.matched_prefix_blocks <= 9));
    let mut con = path.connection.clone();
    let records: Vec<String> = redis::cmd("HVALS")
        .arg(path.key("nodes"))
        .query_async(&mut con)
        .await
        .unwrap();
    assert!(records.iter().all(|raw| {
        let n: Value = serde_json::from_str(raw).unwrap();
        let bytes = n["path"].as_str().unwrap().len() / 2;
        (8..=64).contains(&bytes) && bytes.is_multiple_of(8)
    }));

    // A rejected batch must not apply its earlier valid writes.
    let req = batch(
        "bad",
        vec![
            action(1, 1, &[900], None),
            action(1, 1, &[901, 902], Some(902)),
        ],
    );
    assert!(path.apply_external_kv_batch(req).await.is_err());
    assert!(path
        .match_external_kv(MatchExternalKvRequest {
            hashes: vec![900],
            count_as_hit: false
        })
        .await
        .unwrap()
        .matches
        .is_empty());

    let query = MatchExternalKvRequest {
        hashes: chain.clone(),
        count_as_hit: true,
    };
    let p = path.match_external_kv(query.clone()).await.unwrap();
    let m = memory.match_external_kv(query).await.unwrap();
    assert_eq!(p, m);
    let query = GetExternalKvHitCountsRequest {
        hashes: chain.clone(),
    };
    assert_eq!(
        path.get_external_kv_hit_counts(query.clone())
            .await
            .unwrap(),
        memory.get_external_kv_hit_counts(query).await.unwrap()
    );

    for worker in ["a", "b"] {
        let req = batch(
            worker,
            (1..=3).map(|tier| action(3, tier, &[], None)).collect(),
        );
        path.apply_external_kv_batch(req).await.unwrap();
    }
    let mut con = path.connection.clone();
    assert_eq!(
        redis::cmd("HLEN")
            .arg(path.key("nodes"))
            .query_async::<usize>(&mut con)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        redis::cmd("EXISTS")
            .arg(path.key("blocks"))
            .query_async::<usize>(&mut con)
            .await
            .unwrap(),
        0
    );
}
