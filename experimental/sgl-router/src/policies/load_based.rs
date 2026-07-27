// SPDX-FileCopyrightText: Copyright (c) 2026 The SGLang Authors
// SPDX-License-Identifier: Apache-2.0

use crate::policies::load_scoring::EngineLoadScorer;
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
                    .map(EngineLoadScorer::routing_weight)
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
}
