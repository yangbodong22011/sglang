// SPDX-FileCopyrightText: Copyright (c) 2026 The SGLang Authors
// SPDX-License-Identifier: Apache-2.0

//! Request-level retry integration tests.
//!
//! The first attempt may be retried exactly once, on a different plain worker,
//! only when connection setup fails or the upstream returns 502/503/504 before
//! the response body is exposed to the client. Timeouts, 429, other 4xx/5xx,
//! and failures after a successful streaming response starts are terminal.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::Router;
use http_body_util::BodyExt;
use sgl_router::config::{
    ActiveLoadConfig, Config, DiscoveryBackend, ModelConfig, ObservabilityConfig, PolicyKind,
    ProxyConfig, ServerConfig, StaticUrlsDiscoveryConfig,
};
use sgl_router::discovery::{ModelId, WorkerId, WorkerMode, WorkerSpec};
use sgl_router::policies::{Policy, PolicyRegistry, SelectionContext};
use sgl_router::proxy::Proxy;
use sgl_router::server::app::build_router;
use sgl_router::server::app_context::AppContext;
use sgl_router::tokenizer::TokenizerRegistry;
use sgl_router::workers::{Worker, WorkerRegistry};
use std::sync::Arc;
use std::time::Duration;
use tower::ServiceExt;

#[derive(Debug)]
struct PreferredPolicy {
    worker_ids: Vec<WorkerId>,
}

impl PreferredPolicy {
    fn new(ids: &[&str]) -> Self {
        Self {
            worker_ids: ids.iter().map(|id| WorkerId((*id).into())).collect(),
        }
    }
}

impl Policy for PreferredPolicy {
    fn select(&self, workers: &[Arc<Worker>], _ctx: &SelectionContext<'_>) -> Option<Arc<Worker>> {
        self.worker_ids
            .iter()
            .find_map(|id| workers.iter().find(|w| &w.id == id).cloned())
    }
}

fn config() -> Config {
    Config {
        server: ServerConfig {
            host: "0".into(),
            port: 0,
        },
        observability: ObservabilityConfig::default(),
        model: ModelConfig {
            id: "tiny".into(),
            tokenizer_path: "tests/fixtures/tiny_tokenizer.json".into(),
            policy: PolicyKind::RoundRobin,
            circuit_breaker: None,
            cache_aware: None,
            sticky: None,
        },
        discovery: DiscoveryBackend::StaticUrls(StaticUrlsDiscoveryConfig {
            urls: vec!["http://placeholder:0".into()],
        }),
        proxy: ProxyConfig::default(),
        active_load: ActiveLoadConfig::default(),
    }
}

fn build_app(
    workers: &[(&str, &str)],
    preferred_ids: &[&str],
    request_timeout: Duration,
) -> Router {
    let cfg = config();
    let tokenizers = Arc::new(TokenizerRegistry::load_from_config(&cfg).unwrap());
    let registry = Arc::new(WorkerRegistry::default());
    for (id, url) in workers {
        registry
            .add(WorkerSpec {
                id: WorkerId((*id).into()),
                url: (*url).to_string(),
                mode: WorkerMode::Plain,
                model_ids: vec![ModelId("tiny".into())],
                bootstrap_port: None,
            })
            .unwrap();
    }
    let policies = PolicyRegistry::default();
    policies.insert(
        ModelId("tiny".into()),
        Arc::new(PreferredPolicy::new(preferred_ids)),
    );
    let proxy = Arc::new(Proxy::new(request_timeout).unwrap());
    let ctx = Arc::new(AppContext::new(
        cfg,
        tokenizers,
        proxy,
        registry,
        Arc::new(policies),
    ));
    build_router(ctx)
}

fn chat_request(stream: bool) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("content-type", "application/json")
        .body(Body::from(
            serde_json::to_vec(&serde_json::json!({
                "model": "tiny",
                "messages": [{"role": "user", "content": "retry me"}],
                "stream": stream,
            }))
            .unwrap(),
        ))
        .unwrap()
}

async fn closed_port_url() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);
    url
}

#[tokio::test]
async fn connection_failure_retries_on_a_different_worker() {
    let dead_url = closed_port_url().await;
    let healthy = crate::common::mock_worker::MockWorker::start(vec![]).await;
    let app = build_app(
        &[("dead", &dead_url), ("healthy", &healthy.url)],
        &["dead", "healthy"],
        Duration::from_secs(2),
    );

    let response = app.oneshot(chat_request(false)).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&body).unwrap()["choices"][0]["message"]
            ["content"],
        "ok"
    );
    assert!(
        healthy.captured.lock().unwrap().last_body.is_some(),
        "the alternate worker must receive the retry"
    );
}

#[tokio::test]
async fn gateway_statuses_retry_once_on_a_different_worker() {
    for status in [
        StatusCode::BAD_GATEWAY,
        StatusCode::SERVICE_UNAVAILABLE,
        StatusCode::GATEWAY_TIMEOUT,
    ] {
        let failing = crate::common::mock_worker::MockWorker::start_returning_error(
            status,
            serde_json::json!({"error": "retryable"}),
        )
        .await;
        let healthy = crate::common::mock_worker::MockWorker::start(vec![]).await;
        let app = build_app(
            &[("failing", &failing.url), ("healthy", &healthy.url)],
            &["failing", "healthy"],
            Duration::from_secs(2),
        );

        let response = app.oneshot(chat_request(false)).await.unwrap();
        assert_eq!(
            response.status(),
            StatusCode::OK,
            "{status} should be recovered by the alternate worker"
        );
        assert!(failing.captured.lock().unwrap().last_body.is_some());
        assert!(healthy.captured.lock().unwrap().last_body.is_some());
    }
}

#[tokio::test]
async fn non_retryable_statuses_are_returned_without_another_attempt() {
    for status in [
        StatusCode::INTERNAL_SERVER_ERROR,
        StatusCode::TOO_MANY_REQUESTS,
    ] {
        let failing = crate::common::mock_worker::MockWorker::start_returning_error(
            status,
            serde_json::json!({"error": "terminal"}),
        )
        .await;
        let alternate = crate::common::mock_worker::MockWorker::start(vec![]).await;
        let app = build_app(
            &[("failing", &failing.url), ("alternate", &alternate.url)],
            &["failing", "alternate"],
            Duration::from_secs(2),
        );

        let response = app.oneshot(chat_request(false)).await.unwrap();
        assert_eq!(response.status(), status);
        assert!(failing.captured.lock().unwrap().last_body.is_some());
        assert!(
            alternate.captured.lock().unwrap().last_body.is_none(),
            "{status} must not be retried"
        );
    }
}

#[tokio::test]
async fn timeout_is_not_retried_even_when_an_alternate_is_healthy() {
    let hanging =
        crate::common::mock_worker::MockWorker::start_hanging(Duration::from_secs(5)).await;
    let alternate = crate::common::mock_worker::MockWorker::start(vec![]).await;
    let app = build_app(
        &[("hanging", &hanging.url), ("alternate", &alternate.url)],
        &["hanging", "alternate"],
        Duration::from_millis(100),
    );

    let response = app.oneshot(chat_request(false)).await.unwrap();
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert_eq!(
        response.headers().get("x-router-error-code").unwrap(),
        "upstream_timeout"
    );
    assert!(
        alternate.captured.lock().unwrap().last_body.is_none(),
        "a timeout may have consumed compute and must not be retried"
    );
}

#[tokio::test]
async fn streaming_gateway_status_retries_before_exposing_the_body() {
    let failing = crate::common::mock_worker::MockWorker::start_returning_error(
        StatusCode::SERVICE_UNAVAILABLE,
        serde_json::json!({"error": "retryable"}),
    )
    .await;
    let alternate = crate::common::mock_worker::MockWorker::start(vec![
        "data: {\"choices\":[{\"delta\":{\"content\":\"recovered\"}}]}\n\n",
        "data: [DONE]\n\n",
    ])
    .await;
    let app = build_app(
        &[("failing", &failing.url), ("alternate", &alternate.url)],
        &["failing", "alternate"],
        Duration::from_secs(2),
    );

    let response = app.oneshot(chat_request(true)).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert!(String::from_utf8_lossy(&body).contains("recovered"));
    assert!(failing.captured.lock().unwrap().last_body.is_some());
    assert!(alternate.captured.lock().unwrap().last_body.is_some());
}

#[tokio::test]
async fn streaming_failure_after_successful_headers_is_not_retried() {
    let failing = crate::common::mock_worker::MockWorker::start_returning_partial_body(
        StatusCode::OK,
        b"data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n",
    )
    .await;
    let alternate = crate::common::mock_worker::MockWorker::start(vec![
        "data: {\"choices\":[{\"delta\":{\"content\":\"must-not-run\"}}]}\n\n",
        "data: [DONE]\n\n",
    ])
    .await;
    let app = build_app(
        &[("failing", &failing.url), ("alternate", &alternate.url)],
        &["failing", "alternate"],
        Duration::from_secs(2),
    );

    let response = app.oneshot(chat_request(true)).await.unwrap();
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "successful headers start the stream and commit the worker choice"
    );
    assert!(
        response.into_body().collect().await.is_err(),
        "the truncated upstream stream should reach the client as a body error"
    );
    assert!(
        alternate.captured.lock().unwrap().last_body.is_none(),
        "the router must not retry after a successful stream starts"
    );
}

#[tokio::test]
async fn retry_budget_is_exactly_one_additional_attempt() {
    let first = crate::common::mock_worker::MockWorker::start_returning_error(
        StatusCode::SERVICE_UNAVAILABLE,
        serde_json::json!({"worker": "first"}),
    )
    .await;
    let second = crate::common::mock_worker::MockWorker::start_returning_error(
        StatusCode::BAD_GATEWAY,
        serde_json::json!({"worker": "second"}),
    )
    .await;
    let third = crate::common::mock_worker::MockWorker::start(vec![]).await;
    let app = build_app(
        &[
            ("first", &first.url),
            ("second", &second.url),
            ("third", &third.url),
        ],
        &["first", "second", "third"],
        Duration::from_secs(2),
    );

    let response = app.oneshot(chat_request(false)).await.unwrap();
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert!(first.captured.lock().unwrap().last_body.is_some());
    assert!(second.captured.lock().unwrap().last_body.is_some());
    assert!(
        third.captured.lock().unwrap().last_body.is_none(),
        "the router must stop after the first retry"
    );
}
