// SPDX-FileCopyrightText: Copyright (c) 2026 The SGLang Authors
// SPDX-License-Identifier: Apache-2.0

//! Engine-side load monitoring for pressure-aware routing.
//!
//! SGLang publishes one load record per DP rank at
//! `GET /v1/loads?include=core`.  This module periodically fans that request
//! out to every registered worker, aggregates the DP records into an endpoint
//! view, and atomically publishes an immutable fleet snapshot.  Request-path
//! readers take one [`Arc`] clone; they never wait for polling or an
//! application-level lock.

use crate::discovery::WorkerId;
use crate::workers::WorkerRegistry;
use arc_swap::ArcSwap;
use futures::future::join_all;
use serde::Deserialize;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// Polling and pressure-model defaults.  They intentionally live together:
/// changing the sampling cadence changes how long a snapshot remains useful.
#[derive(Debug, Clone, Copy)]
pub struct LoadMonitorConfig {
    pub poll_interval: Duration,
    pub request_timeout: Duration,
    pub max_snapshot_age: Duration,
    pub target_queue_delay: Duration,
    pub min_routing_weight: f64,
    pub shed_pressure: f64,
}

impl Default for LoadMonitorConfig {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_millis(500),
            request_timeout: Duration::from_millis(400),
            max_snapshot_age: Duration::from_secs(2),
            target_queue_delay: Duration::from_secs(2),
            min_routing_weight: 0.05,
            shed_pressure: 0.98,
        }
    }
}

/// One immutable, atomically published fleet view.
#[derive(Debug)]
pub struct LoadSnapshot {
    pub generation: u64,
    pub published_at: Instant,
    pub workers: HashMap<WorkerId, Arc<WorkerLoadSnapshot>>,
}

impl Default for LoadSnapshot {
    fn default() -> Self {
        Self {
            generation: 0,
            published_at: Instant::now(),
            workers: HashMap::new(),
        }
    }
}

/// Last-known state for one Router worker endpoint.
#[derive(Debug, Clone)]
pub struct WorkerLoadSnapshot {
    pub worker_id: WorkerId,
    pub worker_url: String,
    /// Router-local receive time.  This is used for freshness decisions so a
    /// worker with a skewed wall clock cannot make its sample immortal.
    pub received_at: Option<Instant>,
    pub dp_ranks: Vec<DpLoadSnapshot>,
    pub aggregate: Option<EndpointLoadSnapshot>,
    pub consecutive_failures: u32,
    pub last_error: Option<String>,
}

/// Engine metrics from one DP scheduler.
#[derive(Debug, Clone, Deserialize)]
pub struct DpLoadSnapshot {
    #[serde(default)]
    pub timestamp: f64,
    #[serde(default)]
    pub dp_rank: u32,
    #[serde(default)]
    pub num_running_reqs: u64,
    #[serde(default)]
    pub num_waiting_reqs: u64,
    #[serde(default)]
    pub num_waiting_uncached_tokens: u64,
    #[serde(default)]
    pub num_used_tokens: u64,
    #[serde(default)]
    pub max_total_num_tokens: u64,
    #[serde(default)]
    pub max_running_requests: u64,
    #[serde(default)]
    pub token_usage: f64,
    #[serde(default)]
    pub gen_throughput: f64,
    #[serde(default)]
    pub total_prefill_uncached_tokens: u64,
    #[serde(default)]
    pub total_prefill_busy_us: u64,
}

/// Endpoint-level values consumed directly by routing and admission.
#[derive(Debug, Clone)]
pub struct EndpointLoadSnapshot {
    pub num_running_reqs: u64,
    pub num_waiting_reqs: u64,
    pub num_waiting_uncached_tokens: u64,
    pub num_used_tokens: u64,
    pub max_total_num_tokens: u64,
    pub max_running_requests: u64,
    pub kv_usage: f64,
    pub gen_throughput: f64,
    pub prefill_throughput: f64,
    pub estimated_queue_delay_secs: f64,
    /// Normalized `[0, 1]` endpoint pressure.
    pub pressure: f64,
    /// Relative probability used by [`crate::policies::load_aware`].
    pub routing_weight: f64,
    /// Maximum Router-side concurrent requests admitted to this endpoint.
    pub admission_quota: usize,
}

#[derive(Debug, Deserialize)]
struct LoadsResponse {
    #[serde(default)]
    loads: Vec<DpLoadSnapshot>,
}

/// Freshness/quality classification kept separate from metric values.  Missing
/// data can therefore never be confused with a genuine zero-load worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoadDataStatus {
    Fresh,
    Stale,
    Unavailable,
}

#[derive(Debug)]
pub struct LoadMonitor {
    registry: Arc<WorkerRegistry>,
    client: reqwest::Client,
    config: LoadMonitorConfig,
    snapshot: ArcSwap<LoadSnapshot>,
    generation: AtomicU64,
}

impl LoadMonitor {
    pub fn new(
        registry: Arc<WorkerRegistry>,
        client: reqwest::Client,
        config: LoadMonitorConfig,
    ) -> Arc<Self> {
        Arc::new(Self {
            registry,
            client,
            config,
            snapshot: ArcSwap::from_pointee(LoadSnapshot::default()),
            generation: AtomicU64::new(0),
        })
    }

    pub fn with_defaults(registry: Arc<WorkerRegistry>) -> Arc<Self> {
        let config = LoadMonitorConfig::default();
        let client = reqwest::Client::builder()
            .timeout(config.request_timeout)
            .build()
            .expect("load-monitor HTTP client configuration is valid");
        Self::new(registry, client, config)
    }

    /// Atomically load the current immutable snapshot.
    pub fn snapshot(&self) -> Arc<LoadSnapshot> {
        self.snapshot.load_full()
    }

    #[cfg(test)]
    pub(crate) fn store_snapshot_for_test(&self, snapshot: LoadSnapshot) {
        self.snapshot.store(Arc::new(snapshot));
    }

    pub fn status(&self, worker: &WorkerId, now: Instant) -> LoadDataStatus {
        let snapshot = self.snapshot();
        self.status_in(&snapshot, worker, now)
    }

    fn status_in(
        &self,
        snapshot: &LoadSnapshot,
        worker: &WorkerId,
        now: Instant,
    ) -> LoadDataStatus {
        let Some(load) = snapshot.workers.get(worker) else {
            return LoadDataStatus::Unavailable;
        };
        let (Some(received_at), Some(_)) = (load.received_at, load.aggregate.as_ref()) else {
            return LoadDataStatus::Unavailable;
        };
        if now.saturating_duration_since(received_at) <= self.config.max_snapshot_age {
            LoadDataStatus::Fresh
        } else {
            LoadDataStatus::Stale
        }
    }

    /// Return a routing weight only for a fresh, valid sample.
    pub fn routing_weight(&self, worker: &WorkerId, now: Instant) -> Option<f64> {
        let snapshot = self.snapshot();
        if self.status_in(&snapshot, worker, now) != LoadDataStatus::Fresh {
            return None;
        }
        snapshot
            .workers
            .get(worker)
            .and_then(|s| s.aggregate.as_ref())
            .map(|a| a.routing_weight)
    }

    /// Dynamic admission quota.  An entirely empty monitor fails open during
    /// startup; once any worker has reported, a missing/stale peer gets a
    /// conservative quota of one instead of looking like an idle endpoint.
    pub fn admission_quota(&self, worker: &WorkerId, now: Instant) -> Option<usize> {
        let snapshot = self.snapshot();
        if snapshot.workers.is_empty() {
            return None;
        }
        if self.status_in(&snapshot, worker, now) != LoadDataStatus::Fresh {
            return Some(1);
        }
        Some(
            snapshot
                .workers
                .get(worker)
                .and_then(|s| s.aggregate.as_ref())
                .map(|a| a.admission_quota)
                .unwrap_or(1),
        )
    }

    /// Poll every worker once and publish one complete new generation.
    pub async fn refresh_once(&self) {
        let previous = self.snapshot();
        let workers = self.registry.all();
        let results = join_all(workers.into_iter().map(|worker| {
            let client = self.client.clone();
            async move {
                let id = worker.id.clone();
                let url = worker.url.clone();
                let result = fetch_worker(&client, &url).await;
                (id, url, result)
            }
        }))
        .await;

        let mut next = HashMap::with_capacity(results.len());
        for (id, url, result) in results {
            let entry = match result {
                Ok(dp_ranks) if !dp_ranks.is_empty() => {
                    let aggregate =
                        aggregate_loads(&dp_ranks, self.config, previous.workers.get(&id));
                    WorkerLoadSnapshot {
                        worker_id: id.clone(),
                        worker_url: url,
                        received_at: Some(Instant::now()),
                        dp_ranks,
                        aggregate: Some(aggregate),
                        consecutive_failures: 0,
                        last_error: None,
                    }
                }
                Ok(_) => failure_snapshot(
                    &id,
                    url,
                    previous.workers.get(&id),
                    "response contained no DP load records".to_string(),
                ),
                Err(error) => {
                    failure_snapshot(&id, url, previous.workers.get(&id), error.to_string())
                }
            };
            next.insert(id, Arc::new(entry));
        }

        let generation = self.generation.fetch_add(1, Ordering::Relaxed) + 1;
        self.snapshot.store(Arc::new(LoadSnapshot {
            generation,
            published_at: Instant::now(),
            workers: next,
        }));
    }

    /// Spawn the periodic collector.  The first poll runs immediately.
    pub fn spawn(self: &Arc<Self>) -> LoadMonitorHandle {
        let cancel = CancellationToken::new();
        let monitor = Arc::clone(self);
        let task_cancel = cancel.clone();
        let task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(monitor.config.poll_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = task_cancel.cancelled() => break,
                    _ = ticker.tick() => monitor.refresh_once().await,
                }
            }
        });
        LoadMonitorHandle {
            cancel,
            task: Some(task),
        }
    }

    /// Render pressure-specific Prometheus gauges from one consistent
    /// snapshot.  This is appended to the Router's existing metrics output.
    pub fn render_prometheus(&self) -> String {
        let snapshot = self.snapshot();
        let now = Instant::now();
        let mut out = String::from(
            "# HELP sgl_router_engine_load_waiting_requests SGLang requests waiting across DP ranks\n\
             # TYPE sgl_router_engine_load_waiting_requests gauge\n\
             # HELP sgl_router_engine_load_waiting_uncached_tokens Uncached prefill tokens waiting across DP ranks\n\
             # TYPE sgl_router_engine_load_waiting_uncached_tokens gauge\n\
             # HELP sgl_router_engine_load_kv_usage_ratio KV token-pool usage ratio (0..1)\n\
             # TYPE sgl_router_engine_load_kv_usage_ratio gauge\n\
             # HELP sgl_router_engine_load_gen_throughput_tokens_per_second Current decode throughput\n\
             # TYPE sgl_router_engine_load_gen_throughput_tokens_per_second gauge\n\
             # HELP sgl_router_engine_load_prefill_throughput_tokens_per_second Derived prefill throughput\n\
             # TYPE sgl_router_engine_load_prefill_throughput_tokens_per_second gauge\n\
             # HELP sgl_router_engine_load_estimated_queue_delay_seconds Estimated uncached-prefill queue delay\n\
             # TYPE sgl_router_engine_load_estimated_queue_delay_seconds gauge\n\
             # HELP sgl_router_engine_load_pressure Normalized engine pressure (0..1)\n\
             # TYPE sgl_router_engine_load_pressure gauge\n\
             # HELP sgl_router_engine_load_routing_weight Relative load-aware routing weight\n\
             # TYPE sgl_router_engine_load_routing_weight gauge\n\
             # HELP sgl_router_engine_load_admission_quota Dynamic concurrent-request quota\n\
             # TYPE sgl_router_engine_load_admission_quota gauge\n\
             # HELP sgl_router_engine_load_snapshot_fresh Whether the worker load sample is fresh\n\
             # TYPE sgl_router_engine_load_snapshot_fresh gauge\n",
        );
        let mut workers: Vec<_> = snapshot.workers.values().collect();
        workers.sort_by(|a, b| a.worker_url.cmp(&b.worker_url));
        for worker in workers {
            let escaped = worker
                .worker_url
                .replace('\\', r"\\")
                .replace('"', r#"\""#)
                .replace('\n', r"\n");
            let fresh = u8::from(
                self.status_in(&snapshot, &worker.worker_id, now) == LoadDataStatus::Fresh,
            );
            if let Some(a) = &worker.aggregate {
                out.push_str(&format!(
                    "sgl_router_engine_load_waiting_requests{{worker_url=\"{escaped}\"}} {}\n\
                     sgl_router_engine_load_waiting_uncached_tokens{{worker_url=\"{escaped}\"}} {}\n\
                     sgl_router_engine_load_kv_usage_ratio{{worker_url=\"{escaped}\"}} {}\n\
                     sgl_router_engine_load_gen_throughput_tokens_per_second{{worker_url=\"{escaped}\"}} {}\n\
                     sgl_router_engine_load_prefill_throughput_tokens_per_second{{worker_url=\"{escaped}\"}} {}\n\
                     sgl_router_engine_load_estimated_queue_delay_seconds{{worker_url=\"{escaped}\"}} {}\n\
                     sgl_router_engine_load_pressure{{worker_url=\"{escaped}\"}} {}\n\
                     sgl_router_engine_load_routing_weight{{worker_url=\"{escaped}\"}} {}\n\
                     sgl_router_engine_load_admission_quota{{worker_url=\"{escaped}\"}} {}\n",
                    a.num_waiting_reqs,
                    a.num_waiting_uncached_tokens,
                    a.kv_usage,
                    a.gen_throughput,
                    a.prefill_throughput,
                    a.estimated_queue_delay_secs,
                    a.pressure,
                    a.routing_weight,
                    a.admission_quota
                ));
            }
            out.push_str(&format!(
                "sgl_router_engine_load_snapshot_fresh{{worker_url=\"{escaped}\"}} {fresh}\n"
            ));
        }
        out
    }
}

pub struct LoadMonitorHandle {
    cancel: CancellationToken,
    task: Option<JoinHandle<()>>,
}

impl LoadMonitorHandle {
    pub async fn shutdown(mut self) {
        self.cancel.cancel();
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for LoadMonitorHandle {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

fn failure_snapshot(
    id: &WorkerId,
    url: String,
    previous: Option<&Arc<WorkerLoadSnapshot>>,
    error: String,
) -> WorkerLoadSnapshot {
    match previous {
        Some(old) => WorkerLoadSnapshot {
            worker_id: id.clone(),
            worker_url: url,
            received_at: old.received_at,
            dp_ranks: old.dp_ranks.clone(),
            aggregate: old.aggregate.clone(),
            consecutive_failures: old.consecutive_failures.saturating_add(1),
            last_error: Some(error),
        },
        None => WorkerLoadSnapshot {
            worker_id: id.clone(),
            worker_url: url,
            received_at: None,
            dp_ranks: Vec::new(),
            aggregate: None,
            consecutive_failures: 1,
            last_error: Some(error),
        },
    }
}

async fn fetch_worker(
    client: &reqwest::Client,
    worker_url: &str,
) -> anyhow::Result<Vec<DpLoadSnapshot>> {
    let mut url = reqwest::Url::parse(worker_url)?;
    {
        let mut segments = url
            .path_segments_mut()
            .map_err(|_| anyhow::anyhow!("worker URL cannot be a base URL"))?;
        segments.pop_if_empty();
        segments.extend(["v1", "loads"]);
    }
    url.query_pairs_mut().append_pair("include", "core");
    let response = client.get(url).send().await?.error_for_status()?;
    Ok(response.json::<LoadsResponse>().await?.loads)
}

fn aggregate_loads(
    loads: &[DpLoadSnapshot],
    config: LoadMonitorConfig,
    previous: Option<&Arc<WorkerLoadSnapshot>>,
) -> EndpointLoadSnapshot {
    let sum = |f: fn(&DpLoadSnapshot) -> u64| loads.iter().map(f).sum::<u64>();
    let num_running_reqs = sum(|l| l.num_running_reqs);
    let num_waiting_reqs = sum(|l| l.num_waiting_reqs);
    let num_waiting_uncached_tokens = sum(|l| l.num_waiting_uncached_tokens);
    let num_used_tokens = sum(|l| l.num_used_tokens);
    let max_total_num_tokens = sum(|l| l.max_total_num_tokens);
    let max_running_requests = sum(|l| l.max_running_requests);
    let gen_throughput = loads.iter().map(|l| l.gen_throughput.max(0.0)).sum();
    let total_prefill_tokens = sum(|l| l.total_prefill_uncached_tokens);
    let total_prefill_busy_us = sum(|l| l.total_prefill_busy_us);
    // These engine fields are cumulative counters. Prefer adjacent-snapshot
    // deltas so throughput follows the latest polling window; the first sample
    // (or a counter reset/restart) falls back to the cumulative busy-time
    // average until the next delta is available.
    let previous_counters = previous.map(|worker| {
        let tokens = worker
            .dp_ranks
            .iter()
            .map(|rank| rank.total_prefill_uncached_tokens)
            .sum::<u64>();
        let busy_us = worker
            .dp_ranks
            .iter()
            .map(|rank| rank.total_prefill_busy_us)
            .sum::<u64>();
        (tokens, busy_us)
    });
    let prefill_throughput = match previous_counters {
        Some((old_tokens, old_busy_us))
            if total_prefill_tokens >= old_tokens
                && total_prefill_busy_us > old_busy_us
                && total_prefill_tokens > old_tokens =>
        {
            (total_prefill_tokens - old_tokens) as f64
                / ((total_prefill_busy_us - old_busy_us) as f64 / 1_000_000.0)
        }
        _ if total_prefill_busy_us > 0 => {
            total_prefill_tokens as f64 / (total_prefill_busy_us as f64 / 1_000_000.0)
        }
        _ => 0.0,
    };
    let service_throughput = prefill_throughput.max(gen_throughput);
    let estimated_queue_delay_secs = if num_waiting_uncached_tokens == 0 {
        0.0
    } else if service_throughput > 0.0 {
        num_waiting_uncached_tokens as f64 / service_throughput
    } else {
        // No observed service throughput while work is waiting is maximally
        // pressured, but keep the exported value finite for Prometheus.
        config.target_queue_delay.as_secs_f64().max(0.001)
    };

    let kv_usage = if max_total_num_tokens > 0 {
        num_used_tokens as f64 / max_total_num_tokens as f64
    } else {
        loads.iter().map(|l| l.token_usage).fold(0.0_f64, f64::max)
    }
    .clamp(0.0, 1.0);
    let queue_pressure = ratio(num_waiting_reqs, max_running_requests);
    let uncached_pressure = ratio(num_waiting_uncached_tokens, max_total_num_tokens);
    let target_delay = config.target_queue_delay.as_secs_f64().max(0.001);
    let delay_pressure = (estimated_queue_delay_secs / target_delay).clamp(0.0, 1.0);
    // KV exhaustion is a hard bottleneck, so it is also a floor on the
    // blended score.  The remaining terms distinguish compute/queue pressure
    // while KV still has headroom.
    let blended =
        0.35 * kv_usage + 0.25 * queue_pressure + 0.20 * uncached_pressure + 0.20 * delay_pressure;
    let pressure = kv_usage.max(blended).clamp(0.0, 1.0);
    let routing_weight = (1.0 - pressure).max(config.min_routing_weight);
    let admission_quota = if pressure >= config.shed_pressure {
        0
    } else {
        ((max_running_requests as f64 * routing_weight).floor() as usize).max(1)
    };

    EndpointLoadSnapshot {
        num_running_reqs,
        num_waiting_reqs,
        num_waiting_uncached_tokens,
        num_used_tokens,
        max_total_num_tokens,
        max_running_requests,
        kv_usage,
        gen_throughput,
        prefill_throughput,
        estimated_queue_delay_secs,
        pressure,
        routing_weight,
        admission_quota,
    }
}

fn ratio(numerator: u64, denominator: u64) -> f64 {
    if denominator == 0 {
        f64::from(numerator > 0)
    } else {
        (numerator as f64 / denominator as f64).clamp(0.0, 1.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::discovery::{ModelId, WorkerMode, WorkerSpec};
    use axum::{routing::get, Json, Router};

    fn load(
        rank: u32,
        waiting: u64,
        uncached: u64,
        used: u64,
        capacity: u64,
        max_reqs: u64,
        gen_throughput: f64,
    ) -> DpLoadSnapshot {
        DpLoadSnapshot {
            timestamp: 1.0,
            dp_rank: rank,
            num_running_reqs: 0,
            num_waiting_reqs: waiting,
            num_waiting_uncached_tokens: uncached,
            num_used_tokens: used,
            max_total_num_tokens: capacity,
            max_running_requests: max_reqs,
            token_usage: 0.0,
            gen_throughput,
            total_prefill_uncached_tokens: 0,
            total_prefill_busy_us: 0,
        }
    }

    #[test]
    fn aggregates_dp_capacity_and_pressure() {
        let a = aggregate_loads(
            &[
                load(0, 2, 100, 600, 1_000, 10, 100.0),
                load(1, 3, 200, 700, 1_000, 10, 100.0),
            ],
            LoadMonitorConfig::default(),
            None,
        );
        assert_eq!(a.num_waiting_reqs, 5);
        assert_eq!(a.num_waiting_uncached_tokens, 300);
        assert_eq!(a.max_total_num_tokens, 2_000);
        assert!((a.kv_usage - 0.65).abs() < 1e-9);
        assert!((0.65..1.0).contains(&a.pressure));
        assert!(a.routing_weight <= 0.35);
    }

    #[test]
    fn pressure_reduces_weight_and_quota() {
        let cfg = LoadMonitorConfig::default();
        let cool = aggregate_loads(&[load(0, 0, 0, 100, 1_000, 100, 100.0)], cfg, None);
        let hot = aggregate_loads(&[load(0, 80, 900, 950, 1_000, 100, 10.0)], cfg, None);
        assert!(hot.pressure > cool.pressure);
        assert!(hot.routing_weight < cool.routing_weight);
        assert!(hot.admission_quota < cool.admission_quota);
    }

    #[test]
    fn prefill_throughput_uses_latest_counter_delta() {
        let mut old_rank = load(0, 0, 0, 100, 1_000, 100, 0.0);
        old_rank.total_prefill_uncached_tokens = 10_000;
        old_rank.total_prefill_busy_us = 5_000_000;
        let old = Arc::new(WorkerLoadSnapshot {
            worker_id: WorkerId("w".into()),
            worker_url: "http://w".into(),
            received_at: Some(Instant::now()),
            dp_ranks: vec![old_rank],
            aggregate: None,
            consecutive_failures: 0,
            last_error: None,
        });
        let mut new_rank = load(0, 0, 0, 100, 1_000, 100, 0.0);
        new_rank.total_prefill_uncached_tokens = 11_000;
        new_rank.total_prefill_busy_us = 5_500_000;

        let aggregate = aggregate_loads(&[new_rank], LoadMonitorConfig::default(), Some(&old));

        assert!((aggregate.prefill_throughput - 2_000.0).abs() < 1e-9);
    }

    #[test]
    fn critical_pressure_sheds_new_admissions() {
        let a = aggregate_loads(
            &[load(0, 100, 1_000, 990, 1_000, 100, 1.0)],
            LoadMonitorConfig::default(),
            None,
        );
        assert_eq!(a.admission_quota, 0);
        assert_eq!(a.routing_weight, 0.05);
    }

    async fn start_load_server(body: serde_json::Value) -> String {
        let app = Router::new().route(
            "/v1/loads",
            get(move || {
                let body = body.clone();
                async move { Json(body) }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{address}")
    }

    #[tokio::test]
    async fn refresh_fetches_real_v1_loads_shape_and_publishes_atomically() {
        let url = start_load_server(serde_json::json!({
            "timestamp": "2026-07-27T00:00:00Z",
            "version": "0.test",
            "loads": [
                {
                    "timestamp": 1.0,
                    "dp_rank": 0,
                    "num_running_reqs": 4,
                    "num_waiting_reqs": 2,
                    "num_waiting_uncached_tokens": 128,
                    "num_used_tokens": 700,
                    "max_total_num_tokens": 1000,
                    "max_running_requests": 100,
                    "token_usage": 0.7,
                    "gen_throughput": 50.0
                },
                {
                    "timestamp": 1.0,
                    "dp_rank": 1,
                    "num_running_reqs": 3,
                    "num_waiting_reqs": 1,
                    "num_waiting_uncached_tokens": 64,
                    "num_used_tokens": 600,
                    "max_total_num_tokens": 1000,
                    "max_running_requests": 100,
                    "token_usage": 0.6,
                    "gen_throughput": 40.0
                }
            ]
        }))
        .await;
        let registry = Arc::new(WorkerRegistry::default());
        let id = WorkerId("worker-0".into());
        registry
            .add(WorkerSpec {
                id: id.clone(),
                url,
                mode: WorkerMode::Plain,
                model_ids: vec![ModelId("m".into())],
                bootstrap_port: None,
            })
            .unwrap();
        let monitor = LoadMonitor::with_defaults(registry);

        monitor.refresh_once().await;

        let snapshot = monitor.snapshot();
        assert_eq!(snapshot.generation, 1);
        let worker = snapshot.workers.get(&id).unwrap();
        assert_eq!(worker.dp_ranks.len(), 2);
        assert_eq!(worker.consecutive_failures, 0);
        let aggregate = worker.aggregate.as_ref().unwrap();
        assert_eq!(aggregate.num_running_reqs, 7);
        assert_eq!(aggregate.num_waiting_reqs, 3);
        assert_eq!(aggregate.num_waiting_uncached_tokens, 192);
        assert!((aggregate.kv_usage - 0.65).abs() < 1e-9);
        assert_eq!(monitor.status(&id, Instant::now()), LoadDataStatus::Fresh);
    }

    #[tokio::test]
    async fn failed_poll_is_explicit_and_keeps_last_known_good_values() {
        let registry = Arc::new(WorkerRegistry::default());
        let id = WorkerId("worker-0".into());
        // A closed local port deterministically produces a connection error.
        registry
            .add(WorkerSpec {
                id: id.clone(),
                url: "http://127.0.0.1:9".into(),
                mode: WorkerMode::Plain,
                model_ids: vec![ModelId("m".into())],
                bootstrap_port: None,
            })
            .unwrap();
        let monitor = LoadMonitor::with_defaults(registry);
        let now = Instant::now();
        let mut workers = HashMap::new();
        workers.insert(
            id.clone(),
            Arc::new(WorkerLoadSnapshot {
                worker_id: id.clone(),
                worker_url: "http://127.0.0.1:9".into(),
                received_at: Some(now),
                dp_ranks: vec![load(0, 0, 0, 100, 1_000, 100, 10.0)],
                aggregate: Some(aggregate_loads(
                    &[load(0, 0, 0, 100, 1_000, 100, 10.0)],
                    LoadMonitorConfig::default(),
                    None,
                )),
                consecutive_failures: 0,
                last_error: None,
            }),
        );
        monitor.store_snapshot_for_test(LoadSnapshot {
            generation: 1,
            published_at: now,
            workers,
        });

        monitor.refresh_once().await;

        let snapshot = monitor.snapshot();
        let worker = snapshot.workers.get(&id).unwrap();
        assert_eq!(worker.consecutive_failures, 1);
        assert!(worker.last_error.is_some());
        assert!(worker.aggregate.is_some(), "last-known-good metrics lost");
        assert_eq!(
            worker.received_at,
            Some(now),
            "failure must not refresh age"
        );
    }
}
