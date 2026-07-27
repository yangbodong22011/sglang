// SPDX-FileCopyrightText: Copyright (c) 2026 The SGLang Authors
// SPDX-License-Identifier: Apache-2.0

use crate::policies::{Policy, PolicyCandidate, SelectionContext};
use crate::workers::Worker;
use rand::distributions::{Distribution, WeightedIndex};
use rand::Rng;
use std::sync::Arc;

/// Engine-reported pressure-aware policy.
///
/// Routes proportionally to each worker's remaining headroom. Pressure is the
/// maximum of request saturation, uncached-token queue delay, and the hottest
/// DP rank's KV usage, so one hard bottleneck cannot be hidden by averaging.
#[derive(Debug, Default)]
pub struct LoadBasedPolicy;

impl LoadBasedPolicy {
    /// Constructs a stateless load-based policy.
    pub fn new() -> Self {
        Self
    }

    /// Returns normalized pressure in `[0, 1]`.
    pub fn pressure(load: &crate::load_monitor::AggregateLoad) -> f64 {
        let request_pressure = ratio(load.total_requests, load.max_running_requests);
        let queue_pressure = if load.num_waiting_uncached_tokens == 0 {
            0.0
        } else {
            let throughput = load.prefill_throughput.max(load.gen_throughput);
            if throughput > 0.0 {
                let delay = load.num_waiting_uncached_tokens as f64 / throughput;
                delay / (1.0 + delay)
            } else {
                1.0
            }
        };
        load.max_rank_token_usage
            .max(request_pressure)
            .max(queue_pressure)
            .clamp(0.0, 1.0)
    }

    /// Relative probability used for weighted routing.
    pub fn routing_weight(load: &crate::load_monitor::AggregateLoad) -> f64 {
        1.0 - Self::pressure(load)
    }

    /// Router-side concurrent requests admitted beyond the captured Engine
    /// state. A fully pressured worker or one with no slots gets no new work.
    pub fn admission_quota(load: &crate::load_monitor::AggregateLoad) -> usize {
        let weight = Self::routing_weight(load);
        if load.available_slots == 0 || weight <= f64::EPSILON {
            return 0;
        }
        let quota = (load.available_slots as f64 * weight).floor() as u64;
        usize::try_from(quota.max(1)).unwrap_or(usize::MAX)
    }

    fn select_with_rng<R: Rng + ?Sized>(
        candidates: &[PolicyCandidate],
        rng: &mut R,
    ) -> Option<Arc<Worker>> {
        let weights = candidates
            .iter()
            .map(|candidate| {
                candidate
                    .load
                    .as_ref()
                    .map(Self::routing_weight)
                    .unwrap_or(0.0)
            })
            .collect::<Vec<_>>();
        let distribution = WeightedIndex::new(weights).ok()?;
        Some(Arc::clone(&candidates[distribution.sample(rng)].worker))
    }
}

impl Policy for LoadBasedPolicy {
    /// Selects a worker using engine-reported pressure weights.
    fn select(
        &self,
        candidates: &[PolicyCandidate],
        _ctx: &SelectionContext<'_>,
    ) -> Option<Arc<Worker>> {
        Self::select_with_rng(candidates, &mut rand::thread_rng())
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
    use crate::discovery::{ModelId, WorkerId, WorkerMode, WorkerSpec};
    use crate::load_monitor::AggregateLoad;
    use rand::{rngs::StdRng, SeedableRng};

    fn worker(id: &str) -> Arc<Worker> {
        Arc::new(Worker::new(WorkerSpec {
            id: WorkerId(id.into()),
            url: format!("http://{id}:30000"),
            mode: WorkerMode::Plain,
            model_ids: vec![ModelId("tiny".into())],
            bootstrap_port: None,
        }))
    }

    fn candidate(id: &str, pressure: f64) -> PolicyCandidate {
        PolicyCandidate {
            worker: worker(id),
            load: Some(AggregateLoad {
                max_running_requests: 100,
                available_slots: 100,
                max_rank_token_usage: pressure,
                ..AggregateLoad::default()
            }),
        }
    }

    #[test]
    fn empty_returns_none() {
        let policy = LoadBasedPolicy::new();
        let model = ModelId("tiny".into());
        let ctx = SelectionContext::new(&model, None);
        assert!(policy
            .select(&crate::policies::test_policy_candidates(&[]), &ctx)
            .is_none());
    }

    #[test]
    fn lower_pressure_receives_more_routes() {
        let candidates = vec![candidate("cool", 0.1), candidate("hot", 0.9)];
        let mut rng = StdRng::seed_from_u64(7);
        let cool = (0..2_000)
            .filter(|_| {
                LoadBasedPolicy::select_with_rng(&candidates, &mut rng)
                    .is_some_and(|worker| worker.id.0 == "cool")
            })
            .count();
        assert!(cool > 1_700, "cool worker selected only {cool} times");
    }

    #[test]
    fn pressure_uses_queue_kv_and_throughput() {
        let load = AggregateLoad {
            total_requests: 20,
            max_running_requests: 100,
            num_waiting_uncached_tokens: 100,
            prefill_throughput: 100.0,
            max_rank_token_usage: 0.4,
            ..AggregateLoad::default()
        };
        assert_eq!(LoadBasedPolicy::pressure(&load), 0.5);

        let faster = AggregateLoad {
            prefill_throughput: 900.0,
            ..load.clone()
        };
        assert_eq!(LoadBasedPolicy::pressure(&faster), 0.4);
    }

    #[test]
    fn pressure_reduces_admission_quota() {
        let cool = AggregateLoad {
            max_running_requests: 100,
            available_slots: 100,
            max_rank_token_usage: 0.1,
            ..AggregateLoad::default()
        };
        let hot = AggregateLoad {
            max_rank_token_usage: 0.9,
            ..cool.clone()
        };
        assert_eq!(LoadBasedPolicy::admission_quota(&cool), 90);
        assert_eq!(LoadBasedPolicy::admission_quota(&hot), 9);
    }

    #[test]
    fn full_pressure_sheds_new_work() {
        let load = AggregateLoad {
            max_running_requests: 100,
            available_slots: 100,
            num_waiting_reqs: 1,
            total_requests: 100,
            ..AggregateLoad::default()
        };
        assert_eq!(LoadBasedPolicy::routing_weight(&load), 0.0);
        assert_eq!(LoadBasedPolicy::admission_quota(&load), 0);
    }
}
