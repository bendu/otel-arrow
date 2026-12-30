// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Advisory snapshots; all failures remove balancing constraints.

use super::{Backend, Error, hash, short_name};
use k8s_openapi::{
    api::coordination::v1::{Lease, LeaseSpec},
    apimachinery::pkg::apis::meta::v1::{MicroTime, OwnerReference},
};
use kube::api::{ListParams, ObjectMeta, PostParams};
use otel_arrow_dfe_engine::capability::lease_provider::{LeaseKey, LeaseMembership};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

const MAX_MEMBERS: u32 = 64;
const POOL_LABEL: &str = "otel-arrow.io/lease-pool";

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Config {
    pub(super) enabled: bool,
    pool_id: String,
    headroom_percent: u16,
    minimum_headroom: usize,
    #[serde(with = "humantime_serde")]
    heartbeat_interval: Duration,
    #[serde(with = "humantime_serde")]
    membership_timeout: Duration,
    #[serde(with = "humantime_serde")]
    stability_window: Duration,
    #[serde(with = "humantime_serde")]
    release_interval: Duration,
    #[serde(with = "humantime_serde")]
    handoff_timeout: Duration,
}

impl Config {
    pub(super) fn valid(&self, api_timeout: Duration) -> bool {
        !self.pool_id.is_empty()
            && self.pool_id.len() <= 128
            && self.minimum_headroom <= 64
            && self.headroom_percent <= 100
            && !self.heartbeat_interval.is_zero()
            && self
                .heartbeat_interval
                .saturating_add(api_timeout.saturating_mul(2))
                < self.membership_timeout
            && !self.stability_window.is_zero()
            && !self.release_interval.is_zero()
            && !self.handoff_timeout.is_zero()
            && [
                self.membership_timeout,
                self.stability_window,
                self.release_interval,
                self.handoff_timeout,
            ]
            .into_iter()
            .all(|d| d <= Duration::from_secs(300))
    }
}

struct Peer {
    version: String,
    since: Instant,
    confirmed: bool,
}

struct Refresh(Arc<Pool>);

impl Drop for Refresh {
    fn drop(&mut self) {
        if let Ok(mut state) = self.0.state.lock() {
            state.refreshing = false;
        }
    }
}

#[derive(Default)]
struct State {
    sources: BTreeMap<LeaseKey, usize>,
    reservations: BTreeMap<LeaseKey, bool>,
    cooldown: BTreeMap<LeaseKey, Instant>,
    peers: BTreeMap<String, Peer>,
    members: BTreeSet<String>,
    stable_since: Option<Instant>,
    fresh_at: Option<Instant>,
    last_attempt: Option<Instant>,
    refreshing: bool,
    next_release: Option<Instant>,
    handing_off: Option<LeaseKey>,
}

pub(super) struct Pool {
    config: Config,
    name: String,
    holder: String,
    pod: OwnerReference,
    label: String,
    // Shared only across capability clients; no network I/O while locked.
    state: Mutex<State>,
}

impl Pool {
    pub(super) fn new(backend: &super::Config, config: &Config) -> Result<Self, Error> {
        let env = |name| {
            std::env::var(name)
                .ok()
                .filter(|s| !s.is_empty())
                .ok_or(Error::Config)
        };
        let uid = env("POD_UID")?;
        let name = env("POD_NAME")?;
        if env("POD_NAMESPACE")? != backend.namespace {
            return Err(Error::Config);
        }
        let label = short_name("pool", "id", hash([config.pool_id.as_str()]));
        Ok(Self {
            config: config.clone(),
            name: short_name(&backend.name_prefix, "hb", hash([label.as_str(), &uid])),
            holder: uuid::Uuid::new_v4().to_string(),
            pod: OwnerReference {
                api_version: "v1".into(),
                kind: "Pod".into(),
                name,
                uid,
                ..Default::default()
            },
            label,
            state: Mutex::default(),
        })
    }

    pub(super) fn enroll(
        self: &Arc<Self>,
        key: LeaseKey,
        eligible: bool,
    ) -> Result<Enrollment, Error> {
        if eligible {
            *self
                .state
                .lock()
                .map_err(|_| Error::Registry)?
                .sources
                .entry(key.clone())
                .or_default() += 1;
        }
        Ok(Enrollment {
            pool: Arc::clone(self),
            key,
            eligible,
        })
    }

    fn members(&self, state: &State, now: Instant) -> Option<usize> {
        let fresh = state.fresh_at?;
        let stable = state.stable_since?;
        (now.duration_since(fresh) < self.config.membership_timeout
            && now.duration_since(stable) >= self.config.stability_window)
            .then_some(state.members.len().max(1))
    }

    pub(super) fn membership(&self) -> Option<LeaseMembership> {
        let state = self.state.lock().ok()?;
        Some(LeaseMembership {
            members: self.members(&state, Instant::now())?,
        })
    }

    pub(super) fn refresh(self: &Arc<Self>, backend: &Arc<Backend>) {
        let started = Instant::now();
        {
            let Ok(mut state) = self.state.lock() else {
                return;
            };
            if state.refreshing
                || state.last_attempt.is_some_and(|last| {
                    started.duration_since(last) < self.config.heartbeat_interval
                })
            {
                return;
            }
            state.last_attempt = Some(started);
            state.refreshing = true;
        }
        let refresh = Refresh(Arc::clone(self));
        let backend = Arc::clone(backend);
        // One timed API round trip per pool. Drive it outside candidate renewal
        // so stalled heartbeat/list calls cannot consume a source's fence budget.
        _ = tokio::spawn(async move {
            refresh.0.refresh_once(&backend).await;
            drop(refresh);
        });
    }

    async fn refresh_once(&self, backend: &Backend) {
        let snapshot =
            tokio::time::timeout(backend.config.api_timeout, self.snapshot(backend)).await;
        if let Ok(mut state) = self.state.lock() {
            let Ok(Ok(leases)) = snapshot else { return };
            let now = Instant::now();
            let mut seen = BTreeSet::new();
            let mut live = BTreeSet::from([self.holder.clone()]);
            for (holder, version) in leases {
                if holder == self.holder {
                    continue;
                }
                _ = seen.insert(holder.clone());
                let peer = state.peers.entry(holder.clone()).or_insert_with(|| Peer {
                    version: version.clone(),
                    since: now,
                    confirmed: false,
                });
                if peer.version != version {
                    *peer = Peer {
                        version,
                        since: now,
                        confirmed: true,
                    };
                }
                if peer.confirmed && now.duration_since(peer.since) < self.config.membership_timeout
                {
                    _ = live.insert(holder);
                }
            }
            state.peers.retain(|holder, _| seen.contains(holder));
            if live != state.members
                || state
                    .fresh_at
                    .is_none_or(|last| now.duration_since(last) >= self.config.membership_timeout)
            {
                state.stable_since = Some(now);
                state.members = live;
            }
            state.fresh_at = Some(now);
        }
    }

    async fn snapshot(&self, backend: &Backend) -> Result<Vec<(String, String)>, Error> {
        let api = backend.api().await?;
        let existing = api.get_opt(&self.name).await.map_err(super::classify)?;
        let is_new = existing.is_none();
        let mut heartbeat = existing.unwrap_or_else(|| Lease {
            metadata: ObjectMeta {
                name: Some(self.name.clone()),
                owner_references: Some(vec![self.pod.clone()]),
                labels: Some(BTreeMap::from([(POOL_LABEL.into(), self.label.clone())])),
                ..Default::default()
            },
            ..Default::default()
        });
        if heartbeat.metadata.owner_references.as_ref() != Some(&vec![self.pod.clone()]) {
            return Err(Error::Rejected);
        }
        heartbeat.spec = Some(LeaseSpec {
            holder_identity: Some(self.holder.clone()),
            renew_time: Some(MicroTime(k8s_openapi::jiff::Timestamp::now())),
            ..Default::default()
        });
        _ = if is_new {
            api.create(&PostParams::default(), &heartbeat).await
        } else {
            api.replace(&self.name, &PostParams::default(), &heartbeat)
                .await
        }
        .map_err(super::classify)?;
        let list = api
            .list(
                &ListParams::default()
                    .labels(&format!("{POOL_LABEL}={}", self.label))
                    .limit(MAX_MEMBERS),
            )
            .await
            .map_err(super::classify)?;
        if list
            .metadata
            .continue_
            .is_some_and(|token| !token.is_empty())
        {
            return Err(Error::Unavailable);
        }
        Ok(list
            .items
            .into_iter()
            .filter_map(|lease| {
                Some((
                    lease.spec?.holder_identity?,
                    lease.metadata.resource_version?,
                ))
            })
            .collect())
    }
}

fn targets(m: usize, n: usize, percent: u16, minimum: usize) -> (usize, usize) {
    let n = n.max(1) as u128;
    let m_wide = m as u128;
    let retention = m_wide.div_ceil(n) as usize;
    let percentage = (m_wide * (100 + u128::from(percent))).div_ceil(n * 100) as usize;
    (
        retention,
        m.min(retention.saturating_add(minimum).max(percentage)),
    )
}

pub(super) struct Enrollment {
    pool: Arc<Pool>,
    key: LeaseKey,
    eligible: bool,
}

impl Enrollment {
    pub(super) fn reserve(&self) -> Result<Option<Reservation>, Error> {
        let pool = &self.pool;
        let mut state = pool.state.lock().map_err(|_| Error::Registry)?;
        let now = Instant::now();
        if state.reservations.contains_key(&self.key) {
            return Ok(None);
        }
        if self.eligible
            && let Some(n) = pool.members(&state, now)
        {
            let (_, ceiling) = targets(
                state.sources.len(),
                n,
                pool.config.headroom_percent,
                pool.config.minimum_headroom,
            );
            let used = state
                .reservations
                .keys()
                .filter(|key| state.sources.contains_key(*key))
                .count();
            if used >= ceiling
                || state
                    .cooldown
                    .get(&self.key)
                    .is_some_and(|until| now < *until)
            {
                return Ok(None);
            }
        }
        _ = state.reservations.insert(self.key.clone(), false);
        Ok(Some(Reservation {
            pool: Arc::clone(pool),
            key: self.key.clone(),
            eligible: self.eligible,
        }))
    }
}

impl Drop for Enrollment {
    fn drop(&mut self) {
        if self.eligible
            && let Ok(mut state) = self.pool.state.lock()
            && let Some(count) = state.sources.get_mut(&self.key)
        {
            *count -= 1;
            if *count == 0 {
                _ = state.sources.remove(&self.key);
                _ = state.cooldown.remove(&self.key);
            }
        }
    }
}

pub(super) struct Reservation {
    pool: Arc<Pool>,
    key: LeaseKey,
    eligible: bool,
}

impl Reservation {
    pub(super) fn activate(&self) -> Result<(), Error> {
        let mut state = self.pool.state.lock().map_err(|_| Error::Registry)?;
        *state
            .reservations
            .get_mut(&self.key)
            .ok_or(Error::Registry)? = true;
        Ok(())
    }

    pub(super) fn handoff(&self) -> Option<Instant> {
        if !self.eligible {
            return None;
        }
        let pool = &self.pool;
        let mut state = pool.state.lock().ok()?;
        let now = Instant::now();
        let n = pool.members(&state, now)?;
        if n < 2 || state.handing_off.is_some() || state.next_release.is_some_and(|t| now < t) {
            return None;
        }
        let (retain, _) = targets(
            state.sources.len(),
            n,
            pool.config.headroom_percent,
            pool.config.minimum_headroom,
        );
        let owned = || {
            state
                .reservations
                .iter()
                .filter(|(key, active)| **active && state.sources.contains_key(*key))
        };
        if owned().count() <= retain {
            return None;
        }
        let (lowest, _) = owned().min_by_key(|(key, _)| {
            hash(
                std::iter::once(pool.holder.as_str())
                    .chain(key.segments().iter().map(String::as_str)),
            )
        })?;
        if lowest != &self.key {
            return None;
        }
        let deadline = now + pool.config.handoff_timeout;
        state.handing_off = Some(self.key.clone());
        state.next_release = Some(now + pool.config.release_interval);
        _ = state
            .cooldown
            .insert(self.key.clone(), deadline + pool.config.membership_timeout);
        Some(deadline)
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if let Ok(mut state) = self.pool.state.lock() {
            _ = state.reservations.remove(&self.key);
            if state.handing_off.as_ref() == Some(&self.key) {
                state.handing_off = None;
            }
        }
    }
}

/// Scenario: Eight distinct sources across three freshly confirmed replicas.
/// Guarantees: Targets ceil the average and add bounded failover headroom without multiplying sources.
#[test]
fn balancing_targets_have_failover_headroom() {
    assert_eq!(targets(8, 3, 10, 1), (3, 4));
    assert_eq!(targets(1, 3, 10, 1), (1, 1));
    assert_eq!(targets(8, 1, 10, 1), (8, 8));
    assert_eq!(targets(100, 4, 20, 1), (25, 30));
}

/// Scenario: Two pods share an eligible catalog, including duplicate registrations and a planner.
/// Guarantees: A stable pool limits claims, selects one handoff, then removes restrictions when stale.
#[test]
fn stale_pool_lifts_advisory_limits() {
    let config = Config {
        enabled: true,
        pool_id: "test".into(),
        headroom_percent: 0,
        minimum_headroom: 1,
        heartbeat_interval: Duration::from_secs(1),
        membership_timeout: Duration::from_secs(60),
        stability_window: Duration::from_secs(2),
        release_interval: Duration::from_secs(20),
        handoff_timeout: Duration::from_secs(2),
    };
    let pool = Arc::new(Pool {
        config,
        name: "test".into(),
        holder: "pod-a".into(),
        pod: OwnerReference::default(),
        label: "test".into(),
        state: Mutex::default(),
    });
    let keys: Vec<_> = (0..4)
        .map(|i| LeaseKey::new("g", "p", "receiver", &i.to_string()).unwrap())
        .collect();
    let registrations: Vec<_> = keys
        .iter()
        .map(|key| pool.enroll(key.clone(), true).unwrap())
        .collect();
    let _duplicate = pool.enroll(keys[0].clone(), true).unwrap();
    let planner = pool
        .enroll(keys[0].subordinate("planner", "singleton").unwrap(), false)
        .unwrap();
    let now = Instant::now();
    {
        let mut state = pool.state.lock().unwrap();
        assert_eq!(state.sources.len(), 4);
        state.members = BTreeSet::from(["pod-a".into(), "pod-b".into()]);
        state.stable_since = Some(now - Duration::from_secs(5));
        state.fresh_at = Some(now);
    }
    let reserved: Vec<_> = registrations[..3]
        .iter()
        .map(|r| {
            let reservation = r.reserve().unwrap().unwrap();
            reservation.activate().unwrap();
            reservation
        })
        .collect();
    assert!(registrations[3].reserve().unwrap().is_none());
    assert!(planner.reserve().unwrap().is_some());
    assert_eq!(reserved.iter().filter_map(Reservation::handoff).count(), 1);
    assert_eq!(reserved.iter().filter_map(Reservation::handoff).count(), 0);
    pool.state.lock().unwrap().fresh_at = Some(now - Duration::from_secs(61));
    assert!(pool.membership().is_none());
    assert!(registrations[3].reserve().unwrap().is_some());
}
