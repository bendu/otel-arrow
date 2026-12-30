// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Provider-neutral distributed lease and advisory membership contracts.

use super::error::CapabilityError;
use async_trait::async_trait;
use otel_arrow_dfe_engine_macros::capability;
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

/// Canonical pipeline source identity, with an optional subordinate role.
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct LeaseKey(Vec<String>);

impl LeaseKey {
    fn valid_segment(part: &str) -> bool {
        !part.is_empty() && part.len() <= 256 && !part.chars().any(char::is_control)
    }

    /// Constructs a source key. Segments must be public identifiers, never credentials.
    pub fn new(group: &str, pipeline: &str, node: &str, source: &str) -> Option<Self> {
        let parts = [group, pipeline, node, source];
        parts
            .into_iter()
            .all(Self::valid_segment)
            .then(|| Self(parts.into_iter().map(str::to_owned).collect()))
    }

    /// Constructs a distinct planner or task key subordinate to this source.
    pub fn subordinate(&self, role: &str, id: &str) -> Option<Self> {
        if self.0.len() != 4 || !Self::valid_segment(role) || !Self::valid_segment(id) {
            return None;
        }
        let mut parts = self.0.clone();
        parts.extend([role.to_owned(), id.to_owned()]);
        Some(Self(parts))
    }

    /// Ordered segments for collision-resistant, length-framed provider naming.
    #[must_use]
    pub fn segments(&self) -> &[String] {
        &self.0
    }
}

/// Scenario: Two receiver identities differ only in segment boundaries or subordinate role.
/// Guarantees: A planner, task, or separately configured source never aliases another lease key.
#[test]
fn lease_keys_keep_scope_and_role_boundaries() {
    let source = LeaseKey::new("a", "bc", "node", "source").unwrap();
    assert_ne!(source, LeaseKey::new("ab", "c", "node", "source").unwrap());
    let planner = source.subordinate("planner", "same").unwrap();
    let task = source.subordinate("task", "same").unwrap();
    assert_ne!(planner, task);
    assert_ne!(source, planner);
    assert!(planner.subordinate("task", "same").is_none());
    assert!(LeaseKey::new("", "bc", "node", "source").is_none());
}

/// Opaque backend generation identity, constant across renewals.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct FencingToken([u8; 32]);

impl FencingToken {
    /// Wraps a digest of the provider's exact acquisition tuple.
    #[must_use]
    pub const fn from_digest(digest: [u8; 32]) -> Self {
        Self(digest)
    }
}

/// Candidate state. A consumer with an external progress store must also hold its store fence.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LeaseState {
    /// Confirmed candidate with a conservative local cutoff.
    Active {
        /// Conservative deadline for the last confirmed candidate request.
        valid_until: Instant,
    },
    /// Stop starting work; settle what is already in flight within both deadlines.
    Relinquishing {
        /// Conservative deadline for the last confirmed candidate request.
        valid_until: Instant,
        /// Deadline to finish settlement and begin cleanup.
        handoff_deadline: Instant,
    },
    /// No local authority remains.
    Lost,
}

impl LeaseState {
    /// Earliest applicable local cutoff.
    #[must_use]
    pub fn effective_deadline(self) -> Option<Instant> {
        match self {
            Self::Active { valid_until } => Some(valid_until),
            Self::Relinquishing {
                valid_until,
                handoff_deadline,
            } => Some(valid_until.min(handoff_deadline)),
            Self::Lost => None,
        }
    }
}

/// A confirmed advisory membership snapshot, not an authorization decision.
#[derive(Clone, Copy, Debug)]
pub struct LeaseMembership {
    /// Distinct live replica identities observed in the pool.
    pub members: usize,
}

/// Downcast a capability error's source to this type to retry a bounded acquisition failure.
#[derive(Debug, thiserror::Error)]
#[error("distributed lease backend temporarily unavailable")]
pub struct LeaseUnavailable;

/// An exact candidate generation.
#[async_trait]
pub trait LeaseGuard: Send + Sync {
    /// Opaque generation identity.
    fn fencing_token(&self) -> FencingToken;
    /// Current candidate state including local expiry.
    fn state(&self) -> LeaseState;
    /// Recommended interval before the next confirmation.
    fn renew_interval(&self) -> Duration;
    /// Confirms the same generation; an expired generation cannot be revived.
    async fn renew(&self) -> Result<LeaseState, CapabilityError>;
    /// Releases only this exact generation.
    async fn release(&self) -> Result<(), CapabilityError>;
}

/// A registered source (or subordinate role) that can attempt candidate election.
#[async_trait]
pub trait LeaseRegistration: Send + Sync {
    /// One bounded attempt. `None` is normal contention or advisory backoff.
    async fn try_acquire(&self) -> Result<Option<Box<dyn LeaseGuard>>, CapabilityError>;
    /// Backoff between attempts.
    fn retry_interval(&self) -> Duration;
    /// Fresh, stabilized membership if available. Never grants ownership.
    fn membership(&self) -> Option<LeaseMembership>;
}

/// Resolves distributed candidate leases without exposing backend types.
#[capability(
    name = "lease_provider",
    description = "Distributed candidate leases and advisory replica membership"
)]
pub trait LeaseProvider {
    /// Registers this identity. Only eligible top-level sources count toward balancing.
    fn register(
        &self,
        key: LeaseKey,
        balance_eligible: bool,
    ) -> Result<Arc<dyn LeaseRegistration>, CapabilityError>;
}
