// SPDX-FileCopyrightText: Copyright (c) 2026 The SGLang Authors
// SPDX-License-Identifier: Apache-2.0

//! Weighted routing from SGLang engine load snapshots.

use crate::policies::{Policy, SelectionContext};
use crate::workers::load_monitor::LoadMonitor;
use crate::workers::Worker;
use rand::distributions::{Distribution, WeightedIndex};
use rand::Rng;
use std::sync::Arc;
use std::time::Instant;

/// Chooses a worker with probability proportional to the pressure-derived
/// routing weight published by [`LoadMonitor`].
///
/// Unknown data never masquerades as zero load:
///
/// * before the first fleet sample, every candidate has equal weight;
/// * after sampling starts, missing/stale candidates receive the minimum
///   observed fresh weight, so a failed metrics endpoint cannot attract all
///   traffic;
/// * if no valid positive weight remains, selection falls back to the lowest
///   Router-side in-flight count.
#[derive(Debug)]
pub struct LoadAwarePolicy {
    monitor: Arc<LoadMonitor>,
}

impl LoadAwarePolicy {
    pub fn new(monitor: Arc<LoadMonitor>) -> Self {
        Self { monitor }
    }

    fn select_with_rng<R: Rng + ?Sized>(
        &self,
        workers: &[Arc<Worker>],
        rng: &mut R,
    ) -> Option<Arc<Worker>> {
        if workers.is_empty() {
            return None;
        }
        if workers.len() == 1 {
            return Some(Arc::clone(&workers[0]));
        }

        let now = Instant::now();
        let fresh_weights: Vec<Option<f64>> = workers
            .iter()
            .map(|w| self.monitor.routing_weight(&w.id, now))
            .collect();
        let any_fresh = fresh_weights.iter().any(Option::is_some);
        let unknown_weight = fresh_weights
            .iter()
            .flatten()
            .copied()
            .reduce(f64::min)
            .unwrap_or(1.0);
        let weights: Vec<f64> = fresh_weights
            .into_iter()
            .map(|weight| {
                if any_fresh {
                    weight.unwrap_or(unknown_weight)
                } else {
                    1.0
                }
            })
            .collect();

        match WeightedIndex::new(&weights) {
            Ok(distribution) => Some(Arc::clone(&workers[distribution.sample(rng)])),
            Err(_) => workers
                .iter()
                .min_by_key(|worker| worker.active_load())
                .map(Arc::clone),
        }
    }
}

impl Policy for LoadAwarePolicy {
    fn select(&self, workers: &[Arc<Worker>], _ctx: &SelectionContext<'_>) -> Option<Arc<Worker>> {
        self.select_with_rng(workers, &mut rand::thread_rng())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::discovery::{ModelId, WorkerId, WorkerMode, WorkerSpec};
    use crate::workers::load_monitor::{EndpointLoadSnapshot, LoadSnapshot, WorkerLoadSnapshot};
    use crate::workers::WorkerRegistry;
    use rand::rngs::StdRng;
    use rand::SeedableRng;
    use std::collections::HashMap;

    fn worker(id: &str) -> Arc<Worker> {
        Arc::new(Worker::new(WorkerSpec {
            id: WorkerId(id.into()),
            url: format!("http://{id}:30000"),
            mode: WorkerMode::Plain,
            model_ids: vec![ModelId("m".into())],
            bootstrap_port: None,
        }))
    }

    fn endpoint(weight: f64) -> EndpointLoadSnapshot {
        EndpointLoadSnapshot {
            num_running_reqs: 0,
            num_waiting_reqs: 0,
            num_waiting_uncached_tokens: 0,
            num_used_tokens: 0,
            max_total_num_tokens: 1_000,
            max_running_requests: 100,
            kv_usage: 1.0 - weight,
            gen_throughput: 0.0,
            prefill_throughput: 0.0,
            estimated_queue_delay_secs: 0.0,
            pressure: 1.0 - weight,
            routing_weight: weight,
            admission_quota: 10,
        }
    }

    #[test]
    fn empty_returns_none() {
        let monitor = LoadMonitor::with_defaults(Arc::new(WorkerRegistry::default()));
        let policy = LoadAwarePolicy::new(monitor);
        assert!(policy
            .select_with_rng(&[], &mut StdRng::seed_from_u64(1))
            .is_none());
    }

    #[test]
    fn weighted_selection_favors_cool_worker() {
        let monitor = LoadMonitor::with_defaults(Arc::new(WorkerRegistry::default()));
        let cool = worker("cool");
        let hot = worker("hot");
        let now = Instant::now();
        let mut snapshots = HashMap::new();
        for (worker, weight) in [(&cool, 0.9), (&hot, 0.1)] {
            snapshots.insert(
                worker.id.clone(),
                Arc::new(WorkerLoadSnapshot {
                    worker_id: worker.id.clone(),
                    worker_url: worker.url.clone(),
                    received_at: Some(now),
                    dp_ranks: Vec::new(),
                    aggregate: Some(endpoint(weight)),
                    consecutive_failures: 0,
                    last_error: None,
                }),
            );
        }
        monitor.store_snapshot_for_test(LoadSnapshot {
            generation: 1,
            published_at: now,
            workers: snapshots,
        });
        let policy = LoadAwarePolicy::new(monitor);
        let mut rng = StdRng::seed_from_u64(7);
        let mut cool_picks = 0;
        for _ in 0..2_000 {
            if policy
                .select_with_rng(&[Arc::clone(&cool), Arc::clone(&hot)], &mut rng)
                .unwrap()
                .id
                == cool.id
            {
                cool_picks += 1;
            }
        }
        assert!(
            cool_picks > 1_650,
            "expected ~90% cool-worker picks, got {cool_picks}/2000"
        );
    }
}
