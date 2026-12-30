// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Distributed progress contract. Election and the authoritative store belong to the adapter.

use crate::{CheckpointState, database::Cursor};
use async_trait::async_trait;
use std::{error::Error, num::NonZeroU64, time::Instant};

/// A confirmed ownership epoch and the checkpoint loaded during its acquisition.
pub struct Ownership {
    /// Non-reusable generation, also used to route downstream feedback.
    pub generation: NonZeroU64,
    /// Conservative local deadline measured from before the authority request.
    pub cutoff: Instant,
    /// Last durably acknowledged progress, read under the acquisition lock.
    pub checkpoint: Option<CheckpointState>,
}

/// Error without credentials or source rows in its diagnostic.
pub type AuthorityError = Box<dyn Error + Send + Sync>;

/// The authoritative ownership and cursor store for one logical source.
#[async_trait(?Send)]
pub trait SourceAuthority {
    /// Waits until this instance owns the source; dropping the future stops waiting.
    async fn acquire(&self) -> Result<Ownership, AuthorityError>;

    /// Renews the exact unexpired generation and returns a new conservative cutoff.
    async fn renew(&self, generation: NonZeroU64) -> Result<Instant, AuthorityError>;

    /// Optional deadline for a cooperative handoff, observed after renewal.
    fn handoff_deadline(&self) -> Option<Instant> {
        None
    }

    /// Optional tighter renewal interval imposed by the candidate backend.
    fn renew_interval(&self) -> Option<std::time::Duration> {
        None
    }

    /// Atomically checks the generation, expiry and revision before writing progress.
    async fn commit(
        &self,
        generation: NonZeroU64,
        revision: u64,
        cursor: &Cursor,
    ) -> Result<CheckpointState, AuthorityError>;

    /// Surrenders the exact generation after source cleanup is confirmed.
    async fn release(&self, generation: NonZeroU64) -> Result<(), AuthorityError>;
}
