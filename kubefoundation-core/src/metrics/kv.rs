// Copyright 2026 13eholder
// SPDX-License-Identifier: Apache-2.0

use std::time::Duration;

use metrics::{Unit, counter, describe_counter, describe_histogram, histogram};

const GRPC_REQUESTS_TOTAL: &str = "kubefoundation_grpc_requests_total";
const GRPC_REQUEST_DURATION_SECONDS: &str = "kubefoundation_grpc_request_duration_seconds";
const TXN_CAS_TOTAL: &str = "kubefoundation_txn_cas_total";

pub(super) fn register_descriptions() {
    describe_counter!(
        GRPC_REQUESTS_TOTAL,
        Unit::Count,
        "Total gRPC requests by method and status code"
    );
    describe_histogram!(
        GRPC_REQUEST_DURATION_SECONDS,
        Unit::Seconds,
        "gRPC request duration by method"
    );
    describe_counter!(
        TXN_CAS_TOTAL,
        Unit::Count,
        "Total CAS transactions by mutation kind and outcome"
    );
}

pub(crate) fn record_grpc_request(method: &'static str, code: &'static str, duration: Duration) {
    counter!(GRPC_REQUESTS_TOTAL, "method" => method, "code" => code).increment(1);
    histogram!(GRPC_REQUEST_DURATION_SECONDS, "method" => method).record(duration.as_secs_f64());
}

pub(crate) fn record_txn_cas(is_put: bool, succeeded: bool) {
    let kind = if is_put { "put" } else { "delete" };
    let ok = if succeeded { "true" } else { "false" };
    counter!(TXN_CAS_TOTAL, "kind" => kind, "succeeded" => ok).increment(1);
}
