// SPDX-FileCopyrightText: Copyright (c) 2026 The SGLang Authors
// SPDX-License-Identifier: Apache-2.0

//! Conservative request-level retry classification.
//!
//! This module decides only whether a completed attempt is eligible for one
//! retry. The route owns worker selection and must remove the failed worker
//! from the next candidate set.

use crate::server::error::ApiError;
use axum::body::Body;
use axum::http::{Response, StatusCode};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RetryReason {
    ConnectionFailure,
    BadGateway,
    ServiceUnavailable,
    GatewayTimeout,
}

impl RetryReason {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::ConnectionFailure => "connection_failure",
            Self::BadGateway => "bad_gateway",
            Self::ServiceUnavailable => "service_unavailable",
            Self::GatewayTimeout => "gateway_timeout",
        }
    }
}

/// Return the reason an attempt is eligible for retry.
///
/// Timeouts are excluded because the worker may already be computing. Generic
/// send/read failures and mid-body stream errors are excluded for the same
/// reason. All other HTTP statuses, including 429 and 500, are terminal.
pub(crate) fn retry_reason(result: &Result<Response<Body>, ApiError>) -> Option<RetryReason> {
    match result {
        Err(ApiError::UpstreamUnreachable {
            retryable_connect: true,
            ..
        }) => Some(RetryReason::ConnectionFailure),
        Ok(response) => match response.status() {
            StatusCode::BAD_GATEWAY => Some(RetryReason::BadGateway),
            StatusCode::SERVICE_UNAVAILABLE => Some(RetryReason::ServiceUnavailable),
            StatusCode::GATEWAY_TIMEOUT => Some(RetryReason::GatewayTimeout),
            _ => None,
        },
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::Url;

    fn response(status: StatusCode) -> Result<Response<Body>, ApiError> {
        let mut response = Response::new(Body::empty());
        *response.status_mut() = status;
        Ok(response)
    }

    fn unreachable(retryable_connect: bool) -> Result<Response<Body>, ApiError> {
        Err(ApiError::UpstreamUnreachable {
            worker: Url::parse("http://worker:30000").unwrap(),
            source: anyhow::anyhow!("upstream unavailable"),
            retryable_connect,
        })
    }

    #[test]
    fn connection_establishment_failure_is_retryable() {
        assert_eq!(
            retry_reason(&unreachable(true)),
            Some(RetryReason::ConnectionFailure)
        );
    }

    #[test]
    fn generic_network_failure_and_timeout_are_terminal() {
        assert_eq!(retry_reason(&unreachable(false)), None);

        let timeout = Err(ApiError::UpstreamTimeout {
            worker: Url::parse("http://worker:30000").unwrap(),
        });
        assert_eq!(retry_reason(&timeout), None);
    }

    #[test]
    fn gateway_statuses_map_to_retry_reasons() {
        for (status, expected) in [
            (StatusCode::BAD_GATEWAY, RetryReason::BadGateway),
            (
                StatusCode::SERVICE_UNAVAILABLE,
                RetryReason::ServiceUnavailable,
            ),
            (StatusCode::GATEWAY_TIMEOUT, RetryReason::GatewayTimeout),
        ] {
            assert_eq!(retry_reason(&response(status)), Some(expected));
        }
    }

    #[test]
    fn all_other_http_statuses_are_terminal() {
        for status in [
            StatusCode::OK,
            StatusCode::BAD_REQUEST,
            StatusCode::TOO_MANY_REQUESTS,
            StatusCode::INTERNAL_SERVER_ERROR,
        ] {
            assert_eq!(
                retry_reason(&response(status)),
                None,
                "{status} must not be retried"
            );
        }
    }
}
