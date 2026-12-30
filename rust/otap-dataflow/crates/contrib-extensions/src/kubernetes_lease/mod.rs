// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! In-cluster Kubernetes candidate leases with optional advisory membership.

mod pool;

use async_trait::async_trait;
use k8s_openapi::{
    api::coordination::v1::{Lease, LeaseSpec},
    apimachinery::pkg::apis::meta::v1::MicroTime,
};
use kube::{Api, Client, api::PostParams};
use linkme::distributed_slice;
use otel_arrow_dfe_config::{
    ExtensionId, error::Error as ConfigError, extension::ExtensionUserConfig,
};
use otel_arrow_dfe_engine::{
    ExtensionFactory,
    capability::{
        CapabilityError, CapabilityErrorSource,
        lease_provider::{
            FencingToken, LeaseGuard, LeaseKey, LeaseMembership, LeaseProvider, LeaseRegistration,
            LeaseState, LeaseUnavailable,
        },
    },
    config::ExtensionConfig,
    context::ExtensionContext,
    extension::{ExtensionBundle, ExtensionWrapper},
    extension_capabilities,
    shared::capability::lease_provider::LeaseProvider as SharedLeaseProvider,
};
use otel_arrow_dfe_otap::OTAP_EXTENSION_FACTORIES;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::sync::OnceCell;

/// Extension registration identity.
pub const KUBERNETES_LEASE_URN: &str = "urn:otel:extension:kubernetes_lease";

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    namespace: String,
    name_prefix: String,
    #[serde(with = "humantime_serde")]
    lease_duration: Duration,
    #[serde(with = "humantime_serde")]
    renew_interval: Duration,
    #[serde(with = "humantime_serde")]
    retry_interval: Duration,
    #[serde(with = "humantime_serde")]
    api_timeout: Duration,
    balancing: Option<pool::Config>,
}

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error("invalid Kubernetes lease configuration")]
    Config,
    #[error("Kubernetes Lease API is temporarily unavailable")]
    Unavailable,
    #[error("Kubernetes Lease API rejected the configuration or permissions")]
    Rejected,
    #[error("Kubernetes Lease generation lost")]
    Lost,
    #[error("Kubernetes Lease registration state unavailable")]
    Registry,
}

fn parse(value: &serde_json::Value) -> Result<Config, ConfigError> {
    let fail = || ConfigError::InvalidUserConfig {
        error: Error::Config.to_string(),
    };
    let config: Config = serde_json::from_value(value.clone()).map_err(|_| fail())?;
    let label = |s: &str, max| {
        !s.is_empty()
            && s.len() <= max
            && !s.starts_with('-')
            && !s.ends_with('-')
            && s.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    };
    if !label(&config.namespace, 63)
        || !label(&config.name_prefix, 22)
        || config.lease_duration.as_secs() > 300
        || config.lease_duration.subsec_nanos() != 0
        || config.renew_interval.is_zero()
        || config.retry_interval.is_zero()
        || config.api_timeout.is_zero()
        || config.retry_interval > config.lease_duration
        || config
            .renew_interval
            .saturating_add(config.api_timeout.saturating_mul(3))
            >= config.lease_duration
        || config
            .balancing
            .as_ref()
            .is_some_and(|p| !p.valid(config.api_timeout))
    {
        return Err(fail());
    }
    Ok(config)
}

fn hash(strings: impl IntoIterator<Item = impl AsRef<str>>) -> [u8; 32] {
    let mut hash = Sha256::new();
    for s in strings {
        let bytes = s.as_ref().as_bytes();
        hash.update((bytes.len() as u64).to_be_bytes());
        hash.update(bytes);
    }
    hash.finalize().into()
}

fn short_name(prefix: &str, kind: &str, digest: [u8; 32]) -> String {
    use std::fmt::Write;
    let mut name = format!("{prefix}-{kind}-");
    for byte in &digest[..16] {
        write!(name, "{byte:02x}").expect("writing to String");
    }
    name
}

fn classify(error: kube::Error) -> Error {
    match error {
        kube::Error::Api(status) if matches!(status.code, 400 | 401 | 403 | 422) => Error::Rejected,
        _ => Error::Unavailable,
    }
}

fn conflict(error: &kube::Error) -> bool {
    matches!(error, kube::Error::Api(status) if status.code == 409)
}

struct Backend {
    config: Config,
    errors: CapabilityErrorSource<LeaseProvider>,
    api: OnceCell<Api<Lease>>,
    pool: Option<Arc<pool::Pool>>,
}

impl Backend {
    async fn api(&self) -> Result<&Api<Lease>, Error> {
        self.api
            .get_or_try_init(|| async {
                let config = kube::Config::incluster().map_err(|_| Error::Config)?;
                let kube = Client::try_from(config).map_err(|_| Error::Config)?;
                Ok(Api::namespaced(kube, &self.config.namespace))
            })
            .await
    }
}

#[derive(Clone)]
struct Provider(Arc<Backend>);

impl SharedLeaseProvider for Provider {
    fn register(
        &self,
        key: LeaseKey,
        eligible: bool,
    ) -> Result<Arc<dyn LeaseRegistration>, CapabilityError> {
        let backend = &self.0;
        let name = short_name(&backend.config.name_prefix, "src", hash(key.segments()));
        let enrollment = backend
            .pool
            .as_ref()
            .map(|p| p.enroll(key, eligible))
            .transpose()
            .map_err(|e| backend.errors.error(e))?;
        Ok(Arc::new(Registration {
            backend: Arc::clone(backend),
            name,
            enrollment,
            observed: Mutex::new(None),
            pending: Mutex::new(None),
            serial: tokio::sync::Mutex::new(()),
        }))
    }
}

struct Registration {
    backend: Arc<Backend>,
    name: String,
    enrollment: Option<pool::Enrollment>,
    // Shared capability clients may contend across local cores. The lock covers
    // only the last observation, never a network operation.
    observed: Mutex<Option<(String, Instant)>>,
    pending: Mutex<Option<PendingClaim>>,
    serial: tokio::sync::Mutex<()>,
}

struct PendingClaim {
    uid: Option<String>,
    holder: String,
    transitions: i32,
    acquired: MicroTime,
    deadline: Instant,
}

impl PendingClaim {
    fn matches(&self, generation: &Generation) -> bool {
        self.uid.as_ref().is_none_or(|uid| uid == &generation.uid)
            && self.holder == generation.holder
            && self.transitions == generation.transitions
            && self.acquired == generation.acquired
    }
}

/// Scenario: A Lease update may have succeeded without delivering a response.
/// Guarantees: A pending update can be reconciled only against its exact candidate generation.
#[test]
fn pending_claim_matches_the_exact_generation() {
    let acquired = MicroTime(k8s_openapi::jiff::Timestamp::UNIX_EPOCH);
    let pending = PendingClaim {
        uid: Some("lease-uid".into()),
        holder: "holder".into(),
        transitions: 4,
        acquired: acquired.clone(),
        deadline: Instant::now(),
    };
    let mut generation = Generation {
        uid: "lease-uid".into(),
        holder: "holder".into(),
        transitions: 4,
        acquired,
    };
    assert!(pending.matches(&generation));
    generation.transitions += 1;
    assert!(!pending.matches(&generation));
    generation.transitions -= 1;
    generation.uid = "recreated-lease".into();
    assert!(!pending.matches(&generation));
}

impl Registration {
    async fn acquire(&self) -> Result<Option<Guard>, Error> {
        let backend = &self.backend;
        if let Some(pool) = &backend.pool {
            pool.refresh(backend);
        }
        let reservation = if let Some(enrollment) = &self.enrollment {
            let Some(reservation) = enrollment.reserve()? else {
                return Ok(None);
            };
            Some(reservation)
        } else {
            None
        };
        let start = Instant::now();
        let config = &backend.config;
        let api = backend.api().await?;
        let mut lease = api.get_opt(&self.name).await.map_err(classify)?;
        let recovered = self
            .pending
            .lock()
            .map_err(|_| Error::Registry)?
            .take()
            .and_then(|pending| {
                let generation = Generation::from_lease(lease.as_ref()?)?;
                (pending.matches(&generation) && start < pending.deadline)
                    .then_some((generation, pending.deadline))
            });
        if let Some((generation, deadline)) = recovered {
            return self.confirm(generation, deadline, reservation).map(Some);
        }
        if let Some(current) = &lease
            && current
                .spec
                .as_ref()
                .and_then(|spec| spec.holder_identity.as_ref())
                .is_some()
        {
            let version = current
                .metadata
                .resource_version
                .as_ref()
                .ok_or(Error::Unavailable)?;
            let seconds = current
                .spec
                .as_ref()
                .and_then(|s| s.lease_duration_seconds)
                .filter(|seconds| *seconds > 0)
                .ok_or(Error::Rejected)?;
            let mut observed = self.observed.lock().map_err(|_| Error::Registry)?;
            match &*observed {
                Some((previous, since)) if previous == version => {
                    if since.elapsed() < Duration::from_secs(seconds as u64) {
                        return Ok(None);
                    }
                }
                _ => {
                    *observed = Some((version.clone(), Instant::now()));
                    return Ok(None);
                }
            }
        }
        let is_new = lease.is_none();
        let mut lease = lease.take().unwrap_or_else(|| Lease {
            metadata: kube::api::ObjectMeta {
                name: Some(self.name.clone()),
                ..Default::default()
            },
            ..Default::default()
        });
        let spec = lease.spec.get_or_insert_default();
        let nonce = uuid::Uuid::new_v4().to_string();
        spec.holder_identity = Some(nonce.clone());
        spec.lease_duration_seconds = Some(config.lease_duration.as_secs() as i32);
        let transitions = spec
            .lease_transitions
            .unwrap_or(0)
            .checked_add(1)
            .ok_or(Error::Rejected)?;
        spec.lease_transitions = Some(transitions);
        let timestamp = k8s_openapi::jiff::Timestamp::now();
        let now = MicroTime(
            k8s_openapi::jiff::Timestamp::from_microsecond(timestamp.as_microsecond())
                .map_err(|_| Error::Unavailable)?,
        );
        spec.acquire_time = Some(now.clone());
        spec.renew_time = Some(now.clone());
        let deadline = start + config.lease_duration;
        *self.pending.lock().map_err(|_| Error::Registry)? = Some(PendingClaim {
            uid: lease.metadata.uid.clone(),
            holder: nonce,
            transitions,
            acquired: now,
            deadline,
        });
        let result = if is_new {
            api.create(&PostParams::default(), &lease).await
        } else {
            api.replace(&self.name, &PostParams::default(), &lease)
                .await
        };
        let stored = match result {
            Ok(stored) => stored,
            Err(error) if conflict(&error) => {
                _ = self.pending.lock().map_err(|_| Error::Registry)?.take();
                return Ok(None);
            }
            Err(error) => return Err(classify(error)),
        };
        let generation = Generation::from_lease(&stored).ok_or(Error::Unavailable)?;
        let pending = self
            .pending
            .lock()
            .map_err(|_| Error::Registry)?
            .take()
            .ok_or(Error::Registry)?;
        if !pending.matches(&generation) {
            return Err(Error::Lost);
        }
        self.confirm(generation, deadline, reservation).map(Some)
    }

    fn confirm(
        &self,
        generation: Generation,
        deadline: Instant,
        reservation: Option<pool::Reservation>,
    ) -> Result<Guard, Error> {
        if Instant::now() >= deadline {
            return Err(Error::Lost);
        }
        if let Some(reservation) = &reservation {
            reservation.activate()?;
        }
        Ok(Guard {
            backend: Arc::clone(&self.backend),
            name: self.name.clone(),
            generation,
            // This state box is shared only for exact renew/release calls, not for source I/O.
            state: Mutex::new(LeaseState::Active {
                valid_until: deadline,
            }),
            serial: tokio::sync::Mutex::new(()),
            reservation,
        })
    }
}

#[async_trait]
impl LeaseRegistration for Registration {
    async fn try_acquire(&self) -> Result<Option<Box<dyn LeaseGuard>>, CapabilityError> {
        let timeout = self.backend.config.api_timeout;
        match tokio::time::timeout(timeout, async {
            let _serial = self.serial.lock().await;
            self.acquire().await
        })
        .await
        {
            Ok(Ok(guard)) => Ok(guard.map(|guard| Box::new(guard) as Box<dyn LeaseGuard>)),
            Ok(Err(Error::Unavailable) | Err(Error::Lost)) | Err(_) => {
                Err(self.backend.errors.error(LeaseUnavailable))
            }
            Ok(Err(error)) => Err(self.backend.errors.error(error)),
        }
    }

    fn retry_interval(&self) -> Duration {
        self.backend.config.retry_interval
    }

    fn membership(&self) -> Option<LeaseMembership> {
        self.backend.pool.as_ref()?.membership()
    }
}

#[derive(Eq, PartialEq)]
struct Generation {
    uid: String,
    holder: String,
    transitions: i32,
    acquired: MicroTime,
}

impl Generation {
    fn from_lease(lease: &Lease) -> Option<Self> {
        let spec = lease.spec.as_ref()?;
        Some(Self {
            uid: lease.metadata.uid.clone()?,
            holder: spec.holder_identity.clone()?,
            transitions: spec.lease_transitions?,
            acquired: spec.acquire_time.clone()?,
        })
    }
}

struct Guard {
    backend: Arc<Backend>,
    name: String,
    generation: Generation,
    state: Mutex<LeaseState>,
    serial: tokio::sync::Mutex<()>,
    reservation: Option<pool::Reservation>,
}

impl Guard {
    async fn update(&self, release: bool) -> Result<(), Error> {
        let api = self.backend.api().await?;
        let mut lease = api.get(&self.name).await.map_err(classify)?;
        if Generation::from_lease(&lease).as_ref() != Some(&self.generation) {
            return if release { Ok(()) } else { Err(Error::Lost) };
        }
        let spec: &mut LeaseSpec = lease.spec.as_mut().ok_or(Error::Lost)?;
        if release {
            spec.holder_identity = None;
        } else {
            if self.state() == LeaseState::Lost {
                return Err(Error::Lost);
            }
            spec.renew_time = Some(MicroTime(k8s_openapi::jiff::Timestamp::now()));
        }
        _ = api
            .replace(&self.name, &PostParams::default(), &lease)
            .await
            .map_err(classify)?;
        Ok(())
    }
}

#[async_trait]
impl LeaseGuard for Guard {
    fn fencing_token(&self) -> FencingToken {
        FencingToken::from_digest(hash([
            self.generation.uid.clone(),
            self.generation.holder.clone(),
            self.generation.transitions.to_string(),
            self.generation.acquired.0.to_string(),
        ]))
    }

    fn state(&self) -> LeaseState {
        let Ok(state) = self.state.lock() else {
            return LeaseState::Lost;
        };
        if state
            .effective_deadline()
            .is_some_and(|until| Instant::now() < until)
        {
            *state
        } else {
            LeaseState::Lost
        }
    }

    fn renew_interval(&self) -> Duration {
        self.backend.config.renew_interval
    }

    async fn renew(&self) -> Result<LeaseState, CapabilityError> {
        let backend = &self.backend;
        let result = async {
            let _serial = self.serial.lock().await;
            let previous = self.state();
            let deadline = previous.effective_deadline().ok_or(Error::Lost)?;
            let start = Instant::now();
            tokio::time::timeout_at(
                deadline.min(start + backend.config.api_timeout).into(),
                self.update(false),
            )
            .await
            .map_err(|_| Error::Unavailable)??;
            if Instant::now() >= deadline {
                return Err(Error::Lost);
            }
            let valid_until = start + backend.config.lease_duration;
            // Advisory work follows confirmation and never grants or extends authority.
            if let Some(pool) = &backend.pool {
                pool.refresh(backend);
            }
            let handoff = match previous {
                LeaseState::Relinquishing {
                    handoff_deadline, ..
                } => Some(handoff_deadline),
                _ => self
                    .reservation
                    .as_ref()
                    .and_then(pool::Reservation::handoff),
            };
            let state = match handoff {
                Some(handoff_deadline) => LeaseState::Relinquishing {
                    valid_until,
                    handoff_deadline,
                },
                None => LeaseState::Active { valid_until },
            };
            *self.state.lock().map_err(|_| Error::Registry)? = state;
            Ok(state)
        }
        .await;
        if result.is_err()
            && let Ok(mut state) = self.state.lock()
        {
            *state = LeaseState::Lost;
        }
        result.map_err(|e| backend.errors.error(e))
    }

    async fn release(&self) -> Result<(), CapabilityError> {
        let backend = &self.backend;
        let result = tokio::time::timeout(backend.config.api_timeout, async {
            let _serial = self.serial.lock().await;
            *self.state.lock().map_err(|_| Error::Registry)? = LeaseState::Lost;
            self.update(true).await
        })
        .await
        .map_err(|_| backend.errors.error(Error::Unavailable))?;
        result.map_err(|e| backend.errors.error(e))
    }
}

fn create(
    _: &ExtensionContext,
    name: ExtensionId,
    user: Arc<ExtensionUserConfig>,
    config: &ExtensionConfig,
) -> Result<ExtensionBundle, ConfigError> {
    let parsed = parse(&user.config)?;
    let pool = parsed
        .balancing
        .as_ref()
        .filter(|p| p.enabled)
        .map(|p| pool::Pool::new(&parsed, p).map(Arc::new))
        .transpose()
        .map_err(|e| ConfigError::InvalidUserConfig {
            error: e.to_string(),
        })?;
    let provider = Provider(Arc::new(Backend {
        config: parsed,
        errors: CapabilityErrorSource::new(name.clone()),
        api: OnceCell::new(),
        pool,
    }));
    ExtensionWrapper::builder(name, user, config)
        .passive()
        .cloned()
        .shared::<Provider>(provider)
        .build()
        .map_err(|e| ConfigError::InvalidUserConfig {
            error: e.to_string(),
        })
}

/// Kubernetes lease provider extension factory.
#[allow(unsafe_code)]
#[otel_arrow_dfe_engine::component_inventory(category = Extension)]
#[distributed_slice(OTAP_EXTENSION_FACTORIES)]
pub static KUBERNETES_LEASE: ExtensionFactory = ExtensionFactory {
    name: KUBERNETES_LEASE_URN,
    description: "Kubernetes candidate leases and optional advisory membership",
    documentation_url: "",
    capabilities: Some(extension_capabilities!(shared: Provider => [LeaseProvider])),
    create,
    validate_config: |config| parse(config).map(|_| ()),
};
