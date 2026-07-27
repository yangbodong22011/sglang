// SPDX-FileCopyrightText: Copyright (c) 2026 The SGLang Authors
// SPDX-License-Identifier: Apache-2.0

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use sgl_router::config::{
    ActiveLoadConfig, Config, DiscoveryBackend, LoadMonitorConfig, ModelConfig,
    ObservabilityConfig, PolicyKind, ProxyConfig, ServerConfig, StaticUrlsDiscoveryConfig,
};
use sgl_router::discovery::{ModelId, WorkerId, WorkerMode, WorkerSpec};
use sgl_router::load_monitor::bind_and_serve;
use sgl_router::load_monitor::proto::{
    load_monitor_service_client::LoadMonitorServiceClient, LoadReport, RankLoad, ReportStatus,
    Worker as ReportWorker, WorkerType,
};
use sgl_router::policies::active_load::ActiveLoadRegistry;
use sgl_router::policies::factory::build_registry_with_defaults as build_policy_registry;
use sgl_router::proxy::Proxy;
use sgl_router::server::app::build_router;
use sgl_router::server::app_context::AppContext;
use sgl_router::tokenizer::TokenizerRegistry;
use sgl_router::workers::WorkerRegistry;
use std::sync::Arc;
use std::time::Duration;
use tower::ServiceExt;

fn config(worker_url: &str, load_monitor: LoadMonitorConfig) -> Config {
    Config {
        server: ServerConfig {
            host: "127.0.0.1".into(),
            port: 0,
        },
        observability: ObservabilityConfig::default(),
        model: ModelConfig {
            id: "tiny".into(),
            tokenizer_path: "tests/fixtures/tiny_tokenizer.json".into(),
            policy: PolicyKind::LoadBased,
            circuit_breaker: None,
            cache_aware: None,
            sticky: None,
        },
        discovery: DiscoveryBackend::StaticUrls(StaticUrlsDiscoveryConfig {
            urls: vec![worker_url.to_string()],
        }),
        proxy: ProxyConfig::default(),
        active_load: ActiveLoadConfig::default(),
        load_monitor,
    }
}

#[tokio::test]
async fn full_engine_pressure_rejects_before_proxying() {
    let backend = crate::common::mock_worker::MockWorker::start(vec![]).await;
    let load_config = LoadMonitorConfig {
        enabled: true,
        bind_host: "127.0.0.1".into(),
        bind_port: 0,
        report_ip: Some("127.0.0.1".into()),
    };
    let (monitor, grpc) = bind_and_serve(load_config.clone()).await.unwrap();
    let cfg = config(&backend.url, load_config);

    let registry = Arc::new(WorkerRegistry::default());
    registry
        .add(WorkerSpec {
            id: WorkerId("worker".into()),
            url: backend.url.clone(),
            mode: WorkerMode::Plain,
            model_ids: vec![ModelId("tiny".into())],
            bootstrap_port: None,
        })
        .unwrap();
    monitor.reconcile(registry.all()).await;

    let origin = backend.url.trim_start_matches("http://").to_string();
    let report = LoadReport {
        source_instance_id: "integration-engine".into(),
        sequence_id: 1,
        report_time_unix_ms: 123,
        worker: Some(ReportWorker {
            worker_addr: origin,
            worker_type: WorkerType::Regular as i32,
            model: Some("tiny".into()),
            zone: None,
        }),
        status: ReportStatus::Healthy as i32,
        last_error: None,
        ranks: vec![RankLoad {
            dp_rank: 0,
            snapshot_time_unix_ms: 123,
            num_running_reqs: 10,
            num_waiting_reqs: 0,
            num_waiting_uncached_tokens: 0,
            num_used_tokens: 99,
            num_total_tokens: 99,
            max_total_num_tokens: 100,
            max_running_requests: 10,
            token_usage: 0.99,
            gen_throughput: 10.0,
            cache_hit_rate: 0.0,
            utilization: 1.0,
            prefill_throughput: 10.0,
        }],
    };
    let mut client = LoadMonitorServiceClient::connect(format!("http://{}", grpc.local_addr()))
        .await
        .unwrap();
    client
        .report(tokio_stream::iter(vec![report]))
        .await
        .unwrap();

    let tokenizers = Arc::new(TokenizerRegistry::load_from_config(&cfg).unwrap());
    let policies = Arc::new(build_policy_registry(&cfg).unwrap());
    let proxy = Arc::new(Proxy::new(Duration::from_secs(5)).unwrap());
    let ctx = Arc::new(AppContext::with_active_load_and_monitor(
        cfg,
        tokenizers,
        proxy,
        registry,
        policies,
        ActiveLoadRegistry::with_defaults(),
        Arc::new(monitor.clone()),
    ));
    let app = build_router(ctx);
    let request = Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("content-type", "application/json")
        .body(Body::from(
            serde_json::to_vec(&serde_json::json!({
                "model": "tiny",
                "messages": [{"role": "user", "content": "hi"}],
                "stream": false
            }))
            .unwrap(),
        ))
        .unwrap();

    let response = app.oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        response
            .headers()
            .get("x-router-error-code")
            .and_then(|value| value.to_str().ok()),
        Some("admission_overloaded")
    );
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body).unwrap()["error"]["code"],
        "admission_overloaded"
    );
    assert!(
        backend.captured.lock().unwrap().last_body.is_none(),
        "overloaded request must not reach the Engine"
    );

    grpc.shutdown(&monitor).await;
}
