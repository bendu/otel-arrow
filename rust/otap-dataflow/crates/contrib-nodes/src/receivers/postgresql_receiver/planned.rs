// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Fixed two-task planner and executor for the qualified PostgreSQL demo fixture.

use super::{
    config::{Connection, Watermark},
    leased::{Error, LOCAL_TTL, Leased, RETRY},
};
use async_trait::async_trait;
use otel_arrow_dfe_scraper::{
    AuthorityError, CheckpointState, Ownership, SourceAuthority,
    database::{CompositeCursor, Cursor},
};
use otel_arrow_dfe_telemetry::otel_warn;
use std::{cell::RefCell, num::NonZeroU64, rc::Rc, time::Instant};
use tokio_postgres::{Row, config::Host};

pub(super) const FIXTURE_QUERY: &str = "SELECT event_ts, event_id, actor FROM public.events \
    WHERE event_ts > :last_timestamp \
    OR (event_ts = :last_timestamp AND event_id > :last_tie_breaker) \
    ORDER BY event_ts ASC, event_id ASC";

pub(super) const BOUNDED_SQL: &str = "SELECT event_ts, event_id, actor FROM public.events \
    WHERE (event_ts, event_id) > ($1, $2) AND (event_ts, event_id) <= ($3, $4) \
    ORDER BY event_ts ASC, event_id ASC";

pub(super) type TaskUpper = Rc<RefCell<Option<Cursor>>>;

pub(super) fn qualified_query(statement: &str, watermark: &Watermark) -> bool {
    statement
        .split_ascii_whitespace()
        .eq(FIXTURE_QUERY.split_ascii_whitespace())
        && matches!(
            watermark,
            Watermark::Composite { timestamp, tie_breaker }
                if timestamp.column == "event_ts" && timestamp.bind == "last_timestamp"
                    && tie_breaker.column == "event_id" && tie_breaker.bind == "last_tie_breaker"
        )
}

pub(super) fn check_endpoint(
    database: &tokio_postgres::Config,
    connection: &Connection,
) -> Result<(), Error> {
    // Both roles must see the same sealed fixture. The demo has no replicas,
    // search-path indirection, or alternate host/address selection.
    if database.get_hosts() != [Host::Tcp(connection.host.clone())]
        || !database.get_hostaddrs().is_empty()
        || database.get_dbname() != Some(&connection.database)
        || match database.get_ports() {
            [] => connection.port != 5432,
            [port] => *port != connection.port,
            _ => true,
        }
    {
        return Err(Error::PlannedEndpoint);
    }
    Ok(())
}

pub(super) struct Planned {
    lease: Leased,
    initial: CompositeCursor,
    upper: TaskUpper,
}

impl Planned {
    pub(super) fn new(lease: Leased, initial: &Cursor) -> Result<Self, Error> {
        Ok(Self {
            lease,
            initial: initial.as_composite().ok_or(Error::Checkpoint)?.clone(),
            upper: Rc::new(RefCell::new(None)),
        })
    }

    pub(super) fn task_upper(&self) -> TaskUpper {
        self.upper.clone()
    }

    async fn claim(&self) -> Result<Option<Ownership>, Error> {
        let cutoff = Instant::now() + LOCAL_TTL;
        let Some(row) = self
            .lease
            .sql(
                "SELECT * FROM otel_plan.claim($1,$2,$3,$4,$5)",
                &[
                    &self.lease.source_id,
                    &self.lease.fingerprint,
                    &self.lease.holder,
                    &self.initial.timestamp,
                    &self.initial.tie_breaker,
                ],
            )
            .await?
        else {
            return Ok(None);
        };
        let generation = NonZeroU64::new(read_revision(&row, 0)?).ok_or(Error::Fence)?;
        let revision = read_revision(&row, 1)?;
        let cursor = read_cursor(&row, 2)?;
        let upper = read_cursor(&row, 4)?;
        if cursor
            .compare(&upper)
            .map_err(|_| Error::Checkpoint)?
            .is_gt()
        {
            return Err(Error::Checkpoint);
        }
        *self.upper.borrow_mut() = Some(upper);
        Ok(Some(Ownership {
            generation,
            cutoff,
            checkpoint: Some(CheckpointState { revision, cursor }),
        }))
    }
}

fn read_revision(row: &Row, index: usize) -> Result<u64, Error> {
    let value: i64 = row.try_get(index).map_err(|_| Error::Checkpoint)?;
    u64::try_from(value).map_err(|_| Error::Checkpoint)
}

fn read_cursor(row: &Row, index: usize) -> Result<Cursor, Error> {
    let timestamp = row.try_get(index).map_err(|_| Error::Checkpoint)?;
    let tie = row.try_get(index + 1).map_err(|_| Error::Checkpoint)?;
    Ok(Cursor::composite(timestamp, tie))
}

fn pg_int(value: u64) -> Result<i64, Error> {
    i64::try_from(value).map_err(|_| Error::Fence)
}

#[async_trait(?Send)]
impl SourceAuthority for Planned {
    async fn coordinate(&self) -> Result<(), AuthorityError> {
        let mut observed = None;
        let mut generation: Option<i64> = None;
        loop {
            let attempt = async {
                if !self.lease.candidate(Some(&mut observed)).await? {
                    return Ok(None);
                }
                self.lease
                    .sql(
                        "SELECT * FROM otel_plan.step($1,$2,$3,$4,$5,$6)",
                        &[
                            &self.lease.source_id,
                            &self.lease.fingerprint,
                            &self.lease.holder,
                            &self.initial.timestamp,
                            &self.initial.tie_breaker,
                            &generation,
                        ],
                    )
                    .await?
                    .map(|row| row.try_get(0).map_err(|_| Error::Checkpoint))
                    .transpose()
            };
            generation = match attempt.await {
                Ok(next) => next,
                Err(error @ (Error::Fingerprint | Error::Checkpoint)) => return Err(error.into()),
                Err(error) => {
                    otel_warn!("postgresql.lease_acquire_failed", error = %error);
                    // A timed-out step may have committed; reacquire after the
                    // unknown generation expires, never guess its identity.
                    None
                }
            };
            tokio::time::sleep(RETRY).await;
        }
    }

    async fn acquire(&self) -> Result<Ownership, AuthorityError> {
        loop {
            match self.claim().await {
                Ok(Some(ownership)) => return Ok(ownership),
                Ok(None) => {}
                Err(error @ (Error::Fingerprint | Error::Checkpoint)) => return Err(error.into()),
                Err(error) => otel_warn!("postgresql.lease_acquire_failed", error = %error),
            }
            tokio::time::sleep(RETRY).await;
        }
    }

    async fn renew(&self, generation: NonZeroU64) -> Result<Instant, AuthorityError> {
        let cutoff = Instant::now() + LOCAL_TTL;
        let row = self
            .lease
            .sql(
                "SELECT * FROM otel_plan.renew_task($1,$2,$3)",
                &[
                    &self.lease.source_id,
                    &self.lease.holder,
                    &pg_int(generation.get())?,
                ],
            )
            .await?
            .ok_or(Error::Fence)?;
        if !row.try_get::<_, bool>(0).map_err(|_| Error::Fence)? {
            return Err(Error::Fence.into());
        }
        Ok(cutoff)
    }

    async fn commit(
        &self,
        generation: NonZeroU64,
        revision: u64,
        cursor: &Cursor,
    ) -> Result<CheckpointState, AuthorityError> {
        let position = cursor.as_composite().ok_or(Error::Checkpoint)?;
        let row = self
            .lease
            .sql(
                "SELECT * FROM otel_plan.ack_task($1,$2,$3,$4,$5,$6)",
                &[
                    &self.lease.source_id,
                    &self.lease.holder,
                    &pg_int(generation.get())?,
                    &pg_int(revision)?,
                    &position.timestamp,
                    &position.tie_breaker,
                ],
            )
            .await?
            .ok_or(Error::Fence)?;
        let next = read_revision(&row, 0)?;
        if revision.checked_add(1) != Some(next) {
            return Err(Error::Fence.into());
        }
        Ok(CheckpointState {
            revision: next,
            cursor: cursor.clone(),
        })
    }

    fn finite(&self) -> bool {
        true
    }

    async fn complete(&self, generation: NonZeroU64, revision: u64) -> Result<(), AuthorityError> {
        let row = self
            .lease
            .sql(
                "SELECT * FROM otel_plan.finish_task($1,$2,$3,$4)",
                &[
                    &self.lease.source_id,
                    &self.lease.holder,
                    &pg_int(generation.get())?,
                    &pg_int(revision)?,
                ],
            )
            .await?
            .ok_or(Error::Fence)?;
        if !row.try_get::<_, bool>(0).map_err(|_| Error::Fence)? {
            return Err(Error::Fence.into());
        }
        *self.upper.borrow_mut() = None;
        Ok(())
    }

    async fn release(&self, generation: NonZeroU64) -> Result<(), AuthorityError> {
        _ = self
            .lease
            .sql(
                "SELECT * FROM otel_plan.release_task($1,$2,$3)",
                &[
                    &self.lease.source_id,
                    &self.lease.holder,
                    &pg_int(generation.get())?,
                ],
            )
            .await?;
        Ok(())
    }
}
