// SPDX-FileCopyrightText: Copyright (c) 2026 The SGLang Authors
// SPDX-License-Identifier: Apache-2.0

//! Router-owned abstraction for external prefix-placement providers.
//!
//! Implementations may use the in-memory gRPC KV Indexer, Valkey Radix Tree,
//! Tair KVCM, or another service as long as they preserve the same outcome and
//! failure semantics.

use sgl_kv_indexer::{PrefixIndex, PrefixIndexError, PrefixOutcome};

#[async_trait::async_trait]
pub trait PrefixMatchProvider: Send + Sync {
    async fn match_prefix_for_workers(
        &self,
        hashes: Vec<i64>,
        eligible_worker_addresses: Vec<String>,
    ) -> Result<PrefixOutcome, PrefixIndexError>;

    fn provider_name(&self) -> &'static str;
}

#[async_trait::async_trait]
impl PrefixMatchProvider for sgl_kv_indexer::GrpcPrefixIndex {
    async fn match_prefix_for_workers(
        &self,
        hashes: Vec<i64>,
        eligible_worker_addresses: Vec<String>,
    ) -> Result<PrefixOutcome, PrefixIndexError> {
        PrefixIndex::match_prefix_for_workers(self, hashes, eligible_worker_addresses).await
    }

    fn provider_name(&self) -> &'static str {
        "kv-indexer"
    }
}

#[async_trait::async_trait]
impl PrefixMatchProvider for sgl_kv_indexer::ValkeyRadixPrefixIndex {
    async fn match_prefix_for_workers(
        &self,
        hashes: Vec<i64>,
        eligible_worker_addresses: Vec<String>,
    ) -> Result<PrefixOutcome, PrefixIndexError> {
        PrefixIndex::match_prefix_for_workers(self, hashes, eligible_worker_addresses).await
    }

    fn provider_name(&self) -> &'static str {
        "valkey-radix"
    }
}
