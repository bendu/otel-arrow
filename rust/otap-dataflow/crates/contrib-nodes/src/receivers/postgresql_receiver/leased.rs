// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Experimental in-cluster election. PostgreSQL, not the Lease object, fences progress.

use async_trait::async_trait;
use k8s_openapi::api::coordination::v1::Lease;
use kube::{Api, Client, api::PostParams};
use otel_arrow_dfe_scraper::{
    AuthorityError, CheckpointState, Ownership, SourceAuthority,
    database::{Cursor, LogicalSourceId},
};
use otel_arrow_dfe_telemetry::otel_warn;
use serde::Deserialize;
use std::{
    collections::HashSet,
    num::NonZeroU64,
    sync::{LazyLock, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::OnceCell;
use tokio_postgres::{NoTls, Row, config::SslMode, types::ToSql};

const REQUEST: Duration = Duration::from_secs(2);
pub(super) const RETRY: Duration = Duration::from_secs(1);
const ELECTION_TTL: Duration = Duration::from_secs(8);
// The SQL protocol grants 12s using database time. Measure 9s from before
// the request so waiting for the lock and transport cannot extend authority.
pub(super) const LOCAL_TTL: Duration = Duration::from_secs(9);

// Factory construction and guard drop can occur on different engine threads.
// This mutex protects only registration, never election or the polling path.
static LOCAL_SOURCES: LazyLock<Mutex<HashSet<String>>> = LazyLock::new(Mutex::default);

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct LeasedConfig {
    namespace: String,
    lease_name: String,
    plaintext_coordination_dsn_env: String,
}

impl LeasedConfig {
    pub(super) fn validate(&self) -> Result<(), super::adapter::Error> {
        fn label(value: &str) -> bool {
            !value.is_empty()
                && value.len() <= 63
                && !value.starts_with('-')
                && !value.ends_with('-')
                && value
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        }
        if !label(&self.namespace)
            || !label(&self.lease_name)
            || self.plaintext_coordination_dsn_env.is_empty()
            || !self
                .plaintext_coordination_dsn_env
                .bytes()
                .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
        {
            return Err(super::adapter::Error::Config);
        }
        Ok(())
    }
}

#[derive(Debug, thiserror::Error)]
pub(super) enum Error {
    #[error("invalid or missing plaintext PostgreSQL coordination DSN (requires sslmode=disable)")]
    Dsn,
    #[error(
        "planned mode requires the source and coordination roles to use the same PostgreSQL endpoint and database"
    )]
    PlannedEndpoint,
    #[error("another receiver in this process already registered the leased source")]
    Duplicate,
    #[error("leased source registration unavailable")]
    Registry,
    #[error("Kubernetes Lease request failed")]
    Election,
    #[error("Kubernetes Lease no longer belongs to this receiver")]
    CandidateLost,
    #[error("PostgreSQL coordination request failed")]
    Database,
    #[error(
        "PostgreSQL coordination source is not bootstrapped or its identity/mode does not match"
    )]
    Fingerprint,
    #[error("PostgreSQL coordination request timed out; outcome may be unknown")]
    Timeout,
    #[error("PostgreSQL rejected the ownership generation or checkpoint revision")]
    Fence,
    #[error("PostgreSQL coordination returned an invalid checkpoint")]
    Checkpoint,
}

pub(super) struct Leased {
    config: LeasedConfig,
    pub(super) database: tokio_postgres::Config,
    pub(super) source_id: String,
    pub(super) fingerprint: String,
    pub(super) holder: String,
    api: OnceCell<Api<Lease>>,
    local_keys: [String; 2],
}

impl Leased {
    pub(super) fn new(
        config: &LeasedConfig,
        source_id: String,
        fingerprint: String,
        logical: &LogicalSourceId,
    ) -> Result<Self, Error> {
        let dsn = std::env::var(&config.plaintext_coordination_dsn_env).map_err(|_| Error::Dsn)?;
        let mut database = dsn
            .parse::<tokio_postgres::Config>()
            .map_err(|_| Error::Dsn)?;
        if database.get_ssl_mode() != SslMode::Disable {
            return Err(Error::Dsn);
        }
        _ = database.options(
            "-c statement_timeout=1250 -c lock_timeout=750 -c idle_in_transaction_session_timeout=1250 -c synchronous_commit=on",
        );
        let local_keys = [
            format!("source:{source_id}"),
            format!("query:{}", logical.as_str()),
        ];
        let mut registry = LOCAL_SOURCES.lock().map_err(|_| Error::Registry)?;
        if local_keys.iter().any(|key| registry.contains(key)) {
            return Err(Error::Duplicate);
        }
        registry.extend(local_keys.iter().cloned());
        Ok(Self {
            config: config.clone(),
            database,
            source_id,
            fingerprint,
            holder: uuid::Uuid::new_v4().to_string(),
            api: OnceCell::new(),
            local_keys,
        })
    }

    async fn api(&self) -> Result<&Api<Lease>, Error> {
        self.api
            .get_or_try_init(|| async {
                let config = kube::Config::incluster().map_err(|_| Error::Election)?;
                let kube = Client::try_from(config).map_err(|_| Error::Election)?;
                Ok(Api::namespaced(kube, &self.config.namespace))
            })
            .await
    }

    pub(super) async fn candidate(
        &self,
        observed: Option<&mut Option<(String, Instant)>>,
    ) -> Result<bool, Error> {
        tokio::time::timeout(REQUEST, async {
            let api = self.api().await?;
            let mut lease = api
                .get(&self.config.lease_name)
                .await
                .map_err(|_| Error::Election)?;
            let spec = lease.spec.get_or_insert_default();
            let holder = spec.holder_identity.as_deref().unwrap_or_default();
            if holder != self.holder {
                let Some(observed) = observed else {
                    return Err(Error::CandidateLost);
                };
                if !holder.is_empty() {
                    let version = lease
                        .metadata
                        .resource_version
                        .as_ref()
                        .ok_or(Error::Election)?;
                    match observed {
                        Some((previous, since)) if previous == version => {
                            if since.elapsed() < ELECTION_TTL {
                                return Ok(false);
                            }
                        }
                        _ => {
                            *observed = Some((version.clone(), Instant::now()));
                            return Ok(false);
                        }
                    }
                }
            }
            spec.holder_identity = Some(self.holder.clone());
            spec.lease_duration_seconds = Some(ELECTION_TTL.as_secs() as i32);
            spec.renew_time = Some(k8s_openapi::apimachinery::pkg::apis::meta::v1::MicroTime(
                k8s_openapi::jiff::Timestamp::now(),
            ));
            match api
                .replace(&self.config.lease_name, &PostParams::default(), &lease)
                .await
            {
                Ok(_) => Ok(true),
                Err(kube::Error::Api(status)) if status.code == 409 => Ok(false),
                Err(_) => Err(Error::Election),
            }
        })
        .await
        .map_err(|_| Error::Election)?
    }

    pub(super) async fn sql(
        &self,
        statement: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Option<Row>, Error> {
        tokio::time::timeout(REQUEST, async {
            let (client, connection) = self.database.connect(NoTls).await.map_err(|_| Error::Database)?;
            tokio::select! {
                result = client.query_opt(statement, params) => result.map_err(|error| {
                    if error.code() == Some(&tokio_postgres::error::SqlState::INVALID_PARAMETER_VALUE) {
                        Error::Fingerprint
                    } else {
                        Error::Database
                    }
                }),
                _ = connection => Err(Error::Database),
            }
        }).await.map_err(|_| Error::Timeout)?
    }

    async fn acquire_once(&self) -> Result<Option<Ownership>, Error> {
        let cutoff = Instant::now() + LOCAL_TTL;
        self.sql(
            "SELECT * FROM otel_lease.acquire($1,$2,$3)",
            &[&self.source_id, &self.fingerprint, &self.holder],
        )
        .await?
        .map(|row| {
            let generation: i64 = row.try_get(0).map_err(|_| Error::Checkpoint)?;
            let generation = u64::try_from(generation)
                .ok()
                .and_then(NonZeroU64::new)
                .ok_or(Error::Checkpoint)?;
            let revision: i64 = row.try_get(1).map_err(|_| Error::Checkpoint)?;
            let cursor: Option<String> = row.try_get(2).map_err(|_| Error::Checkpoint)?;
            let checkpoint = match (revision, cursor) {
                (0, None) => None,
                (rev, Some(cursor)) if rev > 0 => Some(CheckpointState {
                    revision: rev as u64,
                    cursor: serde_json::from_str(&cursor).map_err(|_| Error::Checkpoint)?,
                }),
                _ => return Err(Error::Checkpoint),
            };
            Ok(Ownership {
                generation,
                cutoff,
                checkpoint,
            })
        })
        .transpose()
    }
}

impl Drop for Leased {
    fn drop(&mut self) {
        if let Ok(mut registry) = LOCAL_SOURCES.lock() {
            for key in &self.local_keys {
                _ = registry.remove(key);
            }
        }
    }
}

#[async_trait(?Send)]
impl SourceAuthority for Leased {
    async fn acquire(&self) -> Result<Ownership, AuthorityError> {
        let mut observed = None;
        loop {
            let attempt = async {
                if self.candidate(Some(&mut observed)).await? {
                    self.acquire_once().await
                } else {
                    Ok(None)
                }
            };
            match attempt.await {
                Ok(Some(ownership)) => return Ok(ownership),
                Ok(None) => {}
                Err(error @ (Error::Fingerprint | Error::Checkpoint)) => return Err(error.into()),
                Err(error) => otel_warn!("postgresql.lease_acquire_failed", error = %error),
            }
            tokio::time::sleep(RETRY).await;
        }
    }

    async fn renew(&self, generation: NonZeroU64) -> Result<Instant, AuthorityError> {
        if !self.candidate(None).await? {
            return Err(Error::CandidateLost.into());
        }
        let cutoff = Instant::now() + LOCAL_TTL;
        let generation = i64::try_from(generation.get()).map_err(|_| Error::Fence)?;
        let row = self
            .sql(
                "SELECT * FROM otel_lease.renew($1,$2,$3)",
                &[&self.source_id, &self.holder, &generation],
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
        let generation = i64::try_from(generation.get()).map_err(|_| Error::Fence)?;
        let expected = i64::try_from(revision).map_err(|_| Error::Checkpoint)?;
        let encoded = serde_json::to_string(cursor).map_err(|_| Error::Checkpoint)?;
        let row = self
            .sql(
                "SELECT * FROM otel_lease.commit_cursor($1,$2,$3,$4,$5)",
                &[
                    &self.source_id,
                    &self.holder,
                    &generation,
                    &expected,
                    &encoded,
                ],
            )
            .await?
            .ok_or(Error::Fence)?;
        let revision: i64 = row.try_get(0).map_err(|_| Error::Checkpoint)?;
        if expected.checked_add(1) != Some(revision) {
            return Err(Error::Fence.into());
        }
        Ok(CheckpointState {
            revision: revision as u64,
            cursor: cursor.clone(),
        })
    }

    async fn release(&self, generation: NonZeroU64) -> Result<(), AuthorityError> {
        let generation = i64::try_from(generation.get()).map_err(|_| Error::Fence)?;
        _ = self
            .sql(
                "SELECT * FROM otel_lease.release($1,$2,$3)",
                &[&self.source_id, &self.holder, &generation],
            )
            .await?;
        Ok(())
    }
}
