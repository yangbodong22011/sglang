// SPDX-FileCopyrightText: Copyright (c) 2026 The SGLang Authors
// SPDX-License-Identifier: Apache-2.0

use bytes::Bytes;
use rmpv::Value;
use sgl_kv_indexer::{
    bridge::{run_bridge_until, BridgeConfig},
    pb::{
        kv_indexer_client::KvIndexerClient, ApplyExternalKvBatchRequest, ExternalKvAction,
        MatchExternalKvPrefixRequest,
    },
    server_builder, InMemoryKvIndexerBackend, KvIndexerBackend, KvIndexerService,
};
use std::{sync::Arc, time::Duration};
use zeromq::{PubSocket, Socket, SocketSend, ZmqMessage};

fn free_addr() -> std::net::SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

async fn depth(backend: &InMemoryKvIndexerBackend) -> u32 {
    backend
        .match_external_kv_prefix(MatchExternalKvPrefixRequest {
            hashes: vec![1],
            max_blocks: 0,
        })
        .await
        .unwrap()
        .best_prefix_blocks
}

#[tokio::test]
async fn bridge_invalidates_on_connect_and_sequence_gap() {
    let backend = Arc::new(InMemoryKvIndexerBackend::new());
    let server_addr = free_addr();
    let endpoint = format!("http://{server_addr}");
    let store = Arc::clone(&backend);
    let server = tokio::spawn(async move {
        let store: Arc<dyn KvIndexerBackend> = store;
        server_builder()
            .add_service(KvIndexerService::new(store).into_server())
            .serve(server_addr)
            .await
            .unwrap();
    });
    let mut client = loop {
        match KvIndexerClient::connect(endpoint.clone()).await {
            Ok(c) => break c,
            Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
        }
    };
    client
        .apply_external_kv_batch(ApplyExternalKvBatchRequest {
            worker_id: "worker".into(),
            worker_address: "http://worker".into(),
            actions: vec![ExternalKvAction {
                r#type: 1,
                tier: 1,
                hashes: vec![1],
                ..Default::default()
            }],
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(depth(&backend).await, 1);
    let zmq_url = format!("tcp://{}", free_addr());
    let mut publisher = PubSocket::new();
    publisher.bind(&zmq_url).await.unwrap();
    let (stop, done) = tokio::sync::oneshot::channel();
    let bridge = tokio::spawn(run_bridge_until(
        BridgeConfig {
            worker_id: "worker".into(),
            worker_address: "http://worker".into(),
            event_endpoint: zmq_url,
            event_topic: String::new(),
            indexer_endpoint: endpoint,
            clear_tiers: vec![1, 2, 3],
            cache_spec: None,
        },
        async {
            let _ = done.await;
        },
    ));
    tokio::time::timeout(Duration::from_secs(5), async {
        while depth(&backend).await != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    // A new store after connection, then a skipped removal followed by an empty
    // batch. The gap must invalidate the old placement even without a new store.
    let event = Value::Map(vec![
        ("type".into(), "BlockStored".into()),
        ("block_hashes".into(), Value::Array(vec![1.into()])),
        ("parent_block_hash".into(), Value::Nil),
        ("token_ids".into(), Value::Array(vec![42.into()])),
        ("block_size".into(), 1.into()),
        ("medium".into(), "GPU".into()),
    ]);
    for (seq, events, wanted) in [(1u64, vec![event], 1), (3u64, vec![], 0)] {
        let payload = Value::Array(vec![Value::F64(1.0), Value::Array(events), 0.into()]);
        let mut bytes = Vec::new();
        rmpv::encode::write_value(&mut bytes, &payload).unwrap();
        let mut message = ZmqMessage::from(Bytes::new());
        message.push_back(Bytes::copy_from_slice(&seq.to_be_bytes()));
        message.push_back(Bytes::from(bytes));
        publisher.send(message).await.unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while depth(&backend).await != wanted {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    stop.send(()).unwrap();
    bridge.await.unwrap().unwrap();
    server.abort();
}
