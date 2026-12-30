// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Fixed two-task planner and executor for the qualified PostgreSQL demo fixture.

use super::{
    config::{Connection, Watermark},
    leased::{Error, LOCAL_TTL, Leased, ProgressStoreConfig},
};
use async_trait::async_trait;
use otel_arrow_dfe_engine::capability::lease_provider::{
    LeaseGuard, LeaseMembership, LeaseState, LeaseUnavailable,
};
use otel_arrow_dfe_scraper::{
    AuthorityError, CheckpointState, Ownership, SourceAuthority,
    database::{CompositeCursor, Cursor},
};
use otel_arrow_dfe_telemetry::{otel_info, otel_warn};
use serde::Deserialize;
use std::{
    cell::RefCell,
    num::NonZeroU64,
    rc::Rc,
    time::{Duration, Instant},
};
use tokio_postgres::{Row, config::Host};

pub(super) const FIXTURE_QUERY: &str = "SELECT event_ts, event_id, actor FROM public.events \
    WHERE event_ts > :last_timestamp \
    OR (event_ts = :last_timestamp AND event_id > :last_tie_breaker) \
    ORDER BY event_ts ASC, event_id ASC";

pub(super) const BOUNDED_SQL: &str = "SELECT event_ts, event_id, actor FROM public.events \
    WHERE (event_ts, event_id) > ($1, $2) AND (event_ts, event_id) <= ($3, $4) \
    ORDER BY event_ts ASC, event_id ASC";

pub(super) type TaskUpper = Rc<RefCell<Option<Cursor>>>;

const MAX_TASKS: u16 = 64;

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct PlanningConfig {
    pub(super) enabled: bool,
    #[serde(with = "humantime_serde")]
    interval: Duration,
    minimum_tasks: u16,
    maximum_tasks: u16,
    tasks_per_executor: u16,
    #[serde(with = "humantime_serde")]
    upper_bound_lag: Duration,
    strategy: Strategy,
    plan_store: Option<ProgressStoreConfig>,
    balance_acquisition: bool,
}

#[derive(Clone, Default, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum Strategy {
    #[default]
    EvenTimestamp,
}

impl Default for PlanningConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            interval: Duration::from_secs(30),
            minimum_tasks: 2,
            maximum_tasks: MAX_TASKS,
            tasks_per_executor: 2,
            upper_bound_lag: Duration::ZERO,
            strategy: Strategy::EvenTimestamp,
            plan_store: None,
            balance_acquisition: false,
        }
    }
}

impl PlanningConfig {
    pub(super) fn validate(
        &self,
        has_progress_store: bool,
        statement: &str,
        watermark: &Watermark,
    ) -> Result<(), super::adapter::Error> {
        use super::adapter::Error;
        if !self.enabled {
            return Ok(());
        }
        if has_progress_store
            || !qualified_query(statement, watermark)
            || !(1..=self.maximum_tasks).contains(&self.minimum_tasks)
            || self.maximum_tasks > MAX_TASKS
            || !(1..=MAX_TASKS).contains(&self.tasks_per_executor)
            || !(Duration::from_secs(1)..=Duration::from_secs(3600)).contains(&self.interval)
            || self.upper_bound_lag > Duration::from_secs(86400)
            || !self
                .upper_bound_lag
                .subsec_nanos()
                .is_multiple_of(1_000_000)
        {
            return Err(Error::PlannedConfig);
        }
        self.store().ok_or(Error::PlannedConfig)?.validate()
    }

    pub(super) fn store(&self) -> Option<&ProgressStoreConfig> {
        self.plan_store.as_ref()
    }

    fn desired_tasks(&self, membership: Option<LeaseMembership>) -> i32 {
        match self.strategy {
            Strategy::EvenTimestamp => self
                .minimum_tasks
                .max(membership.map_or(0, |view| {
                    view.members
                        .saturating_mul(usize::from(self.tasks_per_executor))
                        .min(usize::from(self.maximum_tasks)) as u16
                }))
                .into(),
        }
    }
}

fn qualified_query(statement: &str, watermark: &Watermark) -> bool {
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
    config: PlanningConfig,
}

impl Planned {
    pub(super) fn new(
        lease: Leased,
        initial: &Cursor,
        config: PlanningConfig,
    ) -> Result<Self, Error> {
        Ok(Self {
            lease,
            initial: initial.as_composite().ok_or(Error::Checkpoint)?.clone(),
            upper: Rc::new(RefCell::new(None)),
            config,
        })
    }

    pub(super) fn task_upper(&self) -> TaskUpper {
        self.upper.clone()
    }

    async fn claim(&self) -> Result<Option<Ownership>, Error> {
        let cutoff = Instant::now() + LOCAL_TTL;
        let members = if self.config.balance_acquisition {
            self.lease
                .registration
                .membership()
                .map(|view| view.members.min(MAX_TASKS.into()) as i32)
        } else {
            None
        };
        let Some(row) = self
            .lease
            .sql(
                "SELECT * FROM otel_plan.claim($1,$2,$3,$4,$5,$6)",
                &[
                    &self.lease.source_id,
                    &self.lease.fingerprint,
                    &self.lease.holder,
                    &self.initial.timestamp,
                    &self.initial.tie_breaker,
                    &members,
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

    async fn planner_step(
        &self,
        guard: &dyn LeaseGuard,
        holder: &str,
        generation: Option<i64>,
        allow_create: bool,
    ) -> Result<Option<i64>, Error> {
        let LeaseState::Active { valid_until } = guard.state() else {
            return Err(Error::CandidateLost);
        };
        if Instant::now() >= valid_until {
            return Err(Error::CandidateLost);
        }
        let desired = self
            .config
            .desired_tasks(self.lease.registration.membership());
        let lag = i64::try_from(self.config.upper_bound_lag.as_millis())
            .map_err(|_| Error::Checkpoint)?;
        tokio::time::timeout_at(
            valid_until.into(),
            self.lease.sql(
                "SELECT * FROM otel_plan.step($1,$2,$3,$4,$5,$6,$7,$8,$9)",
                &[
                    &self.lease.source_id,
                    &self.lease.fingerprint,
                    &holder,
                    &self.initial.timestamp,
                    &self.initial.tie_breaker,
                    &generation,
                    &desired,
                    &lag,
                    &allow_create,
                ],
            ),
        )
        .await
        .map_err(|_| Error::Timeout)??
        .map(|row| row.try_get(0).map_err(|_| Error::Checkpoint))
        .transpose()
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
        let registration = &self.lease.registration;
        let holder = format!("planner:{}", self.lease.holder);
        loop {
            match registration.try_acquire().await {
                Ok(Some(guard)) => {
                    let mut generation = None;
                    let mut next_plan = Instant::now();
                    loop {
                        let now = Instant::now();
                        let allow_create = now >= next_plan;
                        match self
                            .planner_step(guard.as_ref(), &holder, generation, allow_create)
                            .await
                        {
                            Ok(Some(next)) => {
                                if generation != Some(next) {
                                    otel_info!(
                                        "postgresql.planner_acquired",
                                        source_id = self.lease.source_id.as_str(),
                                        ownership_generation = next
                                    );
                                }
                                generation = Some(next);
                                if allow_create {
                                    next_plan = now + self.config.interval;
                                }
                            }
                            Ok(None) => generation = None,
                            Err(error @ (Error::Fingerprint | Error::Checkpoint)) => {
                                if let Err(release) = guard.release().await {
                                    otel_warn!("postgresql.lease_acquire_failed", error = %release);
                                }
                                return Err(error.into());
                            }
                            Err(error) => {
                                otel_warn!("postgresql.lease_acquire_failed", error = %error);
                                break;
                            }
                        }
                        let renew = guard.renew_interval().min(Duration::from_secs(2));
                        let wake = if generation.is_some() {
                            renew.min(next_plan.saturating_duration_since(Instant::now()))
                        } else {
                            renew
                        };
                        tokio::time::sleep(wake).await;
                        match guard.renew().await {
                            Ok(LeaseState::Active { valid_until })
                                if Instant::now() < valid_until => {}
                            Ok(_) => break,
                            Err(error) if error.source.is::<LeaseUnavailable>() => {
                                otel_warn!("postgresql.lease_acquire_failed", error = %error);
                                break;
                            }
                            Err(error) => return Err(error.into()),
                        }
                    }
                    if let Err(error) = guard.release().await {
                        otel_warn!("postgresql.lease_acquire_failed", error = %error);
                    }
                }
                Ok(None) => {}
                Err(error) if error.source.is::<LeaseUnavailable>() => {
                    otel_warn!("postgresql.lease_acquire_failed", error = %error);
                }
                Err(error) => return Err(error.into()),
            }
            tokio::time::sleep(registration.retry_interval()).await;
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
            tokio::time::sleep(self.lease.registration.retry_interval()).await;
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

/// Scenario: Membership is unavailable, returns, or greatly exceeds the fan-out cap.
/// Guarantees: Missing membership falls back to the minimum; fresh sizing stays within bounds.
#[test]
fn desired_tasks_uses_only_available_membership() {
    let settings = PlanningConfig {
        minimum_tasks: 3,
        maximum_tasks: 7,
        tasks_per_executor: 2,
        ..PlanningConfig::default()
    };
    assert_eq!(settings.desired_tasks(None), 3);
    assert_eq!(
        settings.desired_tasks(Some(LeaseMembership { members: 1 })),
        3
    );
    assert_eq!(
        settings.desired_tasks(Some(LeaseMembership { members: 2 })),
        4
    );
    assert_eq!(
        settings.desired_tasks(Some(LeaseMembership {
            members: usize::MAX
        })),
        7
    );
}
