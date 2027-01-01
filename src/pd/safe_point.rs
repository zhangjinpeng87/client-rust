// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! The safe points of the services that need old versions.

use std::time::Duration;

use crate::proto::pdpb;

/// The service that holds the GC safe point back the most.
///
/// PD keeps one safe point per service (the GC worker, a backup, a changefeed) until its time to
/// live is over. The GC safe point of the cluster must not pass any of them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServiceSafePoint {
    /// The name of the service.
    pub service_id: String,
    /// The lowest safe point of all services.
    pub safe_point: u64,
    /// The seconds that the entry has left. `i64::MAX` minus the current Unix time, or more, means
    /// that it never expires.
    pub ttl: i64,
}

impl From<pdpb::UpdateServiceGcSafePointResponse> for ServiceSafePoint {
    fn from(resp: pdpb::UpdateServiceGcSafePointResponse) -> Self {
        ServiceSafePoint {
            service_id: String::from_utf8_lossy(&resp.service_id).into_owned(),
            safe_point: resp.min_safe_point,
            ttl: resp.ttl,
        }
    }
}

/// A time to live as PD takes it: whole seconds, rounded up so that the entry does not end before
/// its time. [`Duration::MAX`] becomes `i64::MAX`, which never expires.
pub(crate) fn ttl_seconds(ttl: Duration) -> i64 {
    let rounded = ttl
        .as_secs()
        .saturating_add((ttl.subsec_nanos() > 0) as u64);
    i64::try_from(rounded).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_time_to_live_is_rounded_up_and_saturates() {
        for (ttl, seconds) in [
            (Duration::ZERO, 0),
            (Duration::from_nanos(1), 1),
            (Duration::from_secs(1), 1),
            (Duration::from_millis(1500), 2),
            (Duration::from_secs(i64::MAX as u64), i64::MAX),
            (Duration::from_secs(i64::MAX as u64 + 1), i64::MAX),
            (Duration::MAX, i64::MAX),
        ] {
            assert_eq!(ttl_seconds(ttl), seconds, "{ttl:?}");
        }
    }

    #[test]
    fn a_response_names_the_service_with_the_lowest_safe_point() {
        let resp = pdpb::UpdateServiceGcSafePointResponse {
            header: None,
            service_id: b"gc_worker".to_vec(),
            ttl: 60,
            min_safe_point: 42,
        };
        assert_eq!(
            ServiceSafePoint::from(resp),
            ServiceSafePoint {
                service_id: "gc_worker".to_owned(),
                safe_point: 42,
                ttl: 60,
            }
        );
    }
}
