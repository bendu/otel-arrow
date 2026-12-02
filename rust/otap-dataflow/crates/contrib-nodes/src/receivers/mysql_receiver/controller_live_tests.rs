// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//! Real native pages through the shared receiver; no substitute rows or scheduler.

use super::*;
use crate::receivers::mysql_receiver::{
    MySqlConnectionConfig, result::tests::page_bytes, worker::tests::Owned as FileWorker,
};
use futures::{FutureExt, future::LocalBoxFuture};
use mysql_async::prelude::Queryable;
use otel_arrow_dfe_config::{SignalType, node::NodeUserConfig, policy::MemoryLimiterMode};
use otel_arrow_dfe_engine::{
    control::{AckMsg, Context8u8, NackMsg, NodeControlMsg},
    error::Error as EngineError,
    local::receiver as local,
    memory_limiter::{
        LocalReceiverAdmissionState, MemoryPressureBehaviorConfig, MemoryPressureChanged,
        MemoryPressureLevel, MemoryPressureState,
    },
    receiver::ReceiverWrapper,
    terminal_state::TerminalState,
    testing::{
        exporter::create_test_pipeline_context,
        receiver::{NotSendValidateContext, TestRuntime},
        test_node,
    },
};
use otel_arrow_dfe_otap::{
    pdata::OtapPdata,
    testing::{next_ack, next_nack},
};
use otel_arrow_dfe_pdata::proto::opentelemetry::{
    common::v1::{KeyValueList, any_value},
    logs::v1::LogsData,
};
use otel_arrow_dfe_pdata_codec::PdataEncoding;
use otel_arrow_dfe_scraper::{
    CheckpointError, CheckpointState, CheckpointStore, DatabaseReceiver, DatabaseReceiverMetrics,
    LeaseError, SourceBinding, database::encode_page,
};
use otel_arrow_dfe_telemetry::reporter::MetricsReporter;
use prost::Message;
use std::{
    cell::{Cell, RefCell},
    panic::AssertUnwindSafe,
    path::Path,
    rc::Rc,
    time::Instant,
};
use tokio::sync::mpsc;
use tracing_subscriber::{Layer, layer::SubscriberExt};

#[path = "controller_live_relay.rs"]
mod relay;

const GUARD: Duration = Duration::from_secs(90);
// SLEEP/BENCHMARK are deliberately forbidden by the production query contract.
const SLOW_QUERY: &str = "SELECT COUNT(*) FROM information_schema.COLLATIONS a CROSS JOIN information_schema.COLLATIONS b CROSS JOIN information_schema.COLLATIONS c CROSS JOIN information_schema.COLLATIONS d WHERE a.ID + b.ID + c.ID + d.ID > 0";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Outcome {
    #[default]
    Success,
    Limit,
    Unsupported,
    Deadline,
    Unavailable,
    Cancelled,
    Other,
}

fn outcome<T>(result: &Result<T>) -> Outcome {
    match result {
        Ok(_) => Outcome::Success,
        Err(MySqlAdapterError::Result(MySqlResultError::Limit)) => Outcome::Limit,
        Err(MySqlAdapterError::Result(MySqlResultError::Value(
            MySqlValueError::UnsupportedType,
        ))) => Outcome::Unsupported,
        Err(MySqlAdapterError::Session(
            MySqlSessionError::StatementDeadline
            | MySqlSessionError::Worker(MySqlWorkerError::Deadline),
        )) => Outcome::Deadline,
        Err(MySqlAdapterError::UnavailableAfterCleanup) => Outcome::Unavailable,
        Err(MySqlAdapterError::Session(MySqlSessionError::Worker(MySqlWorkerError::Cancelled))) => {
            Outcome::Cancelled
        }
        Err(_) => Outcome::Other,
    }
}

#[derive(Clone, Default)]
struct Observations {
    validations: usize,
    executions: usize,
    reconnects: usize,
    joined: bool,
    connection: u32,
    input: Option<Cursor>,
    last_row: Option<Cursor>,
    rows: usize,
    outcome: Outcome,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Event {
    Validated,
    Executing,
    Executed,
    Reconnected,
}

struct PauseSignal(mpsc::Sender<()>);

impl<S: tracing::Subscriber> Layer<S> for PauseSignal {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if event.metadata().name() == "database_receiver.source_paused" {
            // Observe only the fixed event name; never capture SQL, fields, credentials or rows.
            self.0
                .try_send(())
                .expect("one source-local pause per scenario");
        }
    }
}

struct Observed {
    inner: Owned,
    state: Rc<RefCell<Observations>>,
    events: mpsc::Sender<(Event, Outcome)>,
}

#[async_trait(?Send)]
impl DriverAdapter for Observed {
    type Error = MySqlAdapterError;
    type Cancellation = MySqlCancellation;

    fn system(&self) -> DatabaseSystem {
        self.inner.system()
    }
    fn begin_operation(&mut self) -> Result<Self::Cancellation> {
        self.inner.begin_operation()
    }
    fn is_retryable(error: &Self::Error) -> bool {
        MySqlAdapter::is_retryable(error)
    }
    fn should_pause_source(error: &Self::Error) -> bool {
        MySqlAdapter::should_pause_source(error)
    }
    fn classify_error(error: &Self::Error) -> ReceiverErrorKind {
        MySqlAdapter::classify_error(error)
    }
    async fn validate_query(&mut self, query: &CompiledQuery) -> Result<Vec<ColumnMetadata>> {
        let result = self.inner.validate_query(query).await;
        let connection = if result.is_ok() {
            session_id(self.inner.session.as_mut().unwrap()).await
        } else {
            0
        };
        {
            let mut state = self.state.borrow_mut();
            state.validations += 1;
            state.connection = connection;
            state.outcome = outcome(&result);
        }
        self.events
            .try_send((Event::Validated, outcome(&result)))
            .expect("bounded observation queue");
        result
    }
    async fn execute(
        &mut self,
        query: &CompiledQuery,
        cursor: &Cursor,
        on_failure: &dyn Fn(),
    ) -> Result<QueryPage> {
        {
            let mut state = self.state.borrow_mut();
            state.executions += 1;
            state.input = Some(cursor.clone());
        }
        self.events
            .try_send((Event::Executing, Outcome::Success))
            .expect("bounded observation queue");
        let result = self.inner.execute(query, cursor, on_failure).await;
        {
            let mut state = self.state.borrow_mut();
            state.outcome = outcome(&result);
            state.rows = result.as_ref().map_or(0, |page| page.rows.len());
            state.last_row = result
                .as_ref()
                .ok()
                .and_then(|page| page.rows.last().map(|row| row.cursor.clone()));
        }
        self.events
            .try_send((Event::Executed, outcome(&result)))
            .expect("bounded observation queue");
        result
    }
    async fn reconnect(&mut self, query: &CompiledQuery) -> Result<()> {
        let result = self.inner.reconnect(query).await;
        {
            let mut state = self.state.borrow_mut();
            state.reconnects += 1;
            state.outcome = outcome(&result);
        }
        self.events
            .try_send((Event::Reconnected, outcome(&result)))
            .expect("bounded observation queue");
        result
    }
    async fn shutdown(&mut self) -> Result<()> {
        let result = self.inner.shutdown().await;
        self.state.borrow_mut().joined = result.is_ok();
        result
    }
}

struct BoundedReceiver {
    inner: DatabaseReceiver<Observed>,
    incompatible: bool,
}

#[async_trait(?Send)]
impl local::Receiver<OtapPdata> for BoundedReceiver {
    async fn start(
        self: Box<Self>,
        controls: local::ControlChannel<OtapPdata>,
        effects: local::EffectHandler<OtapPdata>,
    ) -> std::result::Result<TerminalState, EngineError> {
        let result = tokio::time::timeout(
            GUARD + Duration::from_secs(30),
            local::Receiver::start(Box::new(self.inner), controls, effects),
        )
        .await
        .expect("receiver completes after validation or shutdown");
        if self.incompatible {
            assert!(
                matches!(
                    result,
                    Err(EngineError::ReceiverError {
                        kind: ReceiverErrorKind::Configuration,
                        ..
                    })
                ),
                "incompatible checkpoint is rejected before native work"
            );
            Ok(TerminalState::default())
        } else {
            result
        }
    }
}

struct Harness {
    ctx: NotSendValidateContext<OtapPdata>,
    store: CheckpointStore,
    files: FileWorker,
    events: mpsc::Receiver<(Event, Outcome)>,
    paused: mpsc::Receiver<()>,
    state: Rc<RefCell<Observations>>,
    credentials: Rc<Cell<usize>>,
    admission: LocalReceiverAdmissionState,
    stopped: bool,
}

impl Harness {
    async fn event(&mut self, expected: Event) -> Outcome {
        loop {
            let (event, outcome) = self
                .events
                .recv()
                .await
                .expect("native operation completion");
            if event == expected {
                return outcome;
            }
        }
    }
    async fn send(&self, message: NodeControlMsg<OtapPdata>) {
        self.ctx
            .send_control_msg(message)
            .await
            .expect("control route");
    }
    async fn barrier(&self) {
        let (reports, reporter) = MetricsReporter::create_new_and_receiver(16);
        self.send(NodeControlMsg::CollectTelemetry {
            metrics_reporter: reporter,
        })
        .await;
        let mut reported = false;
        while reports.recv_async().await.is_ok() {
            reported = true;
        }
        assert!(reported, "controller processed preceding controls");
    }
    async fn pressure(&self, generation: u64, level: MemoryPressureLevel) {
        self.send(NodeControlMsg::MemoryPressureChanged {
            update: MemoryPressureChanged {
                generation,
                level,
                ..MemoryPressureChanged::initial()
            },
        })
        .await;
        self.barrier().await;
    }
    async fn checkpoint(&mut self, expected: Option<CheckpointState>) {
        let store = self.store.clone();
        // Reuse an owned, capacity-one worker: filesystem/lease probes never block the pipeline.
        let (actual, excluded) = self
            .files
            .run::<_, MySqlWorkerError>(&MySqlOperation::new(GUARD).unwrap(), move |_| {
                Box::pin(async move {
                    let state = store.read().expect("checkpoint read");
                    Ok((
                        state,
                        matches!(SourceBinding::acquire(store), Err(LeaseError::AlreadyOwned)),
                    ))
                })
            })
            .await
            .expect("filesystem probe completed");
        assert!(
            actual == expected,
            "durable cursor and revision match acknowledged output"
        );
        assert!(excluded, "the real source binding stays exclusive");
    }
    async fn page(&mut self) -> OtapPdata {
        self.ctx.recv().await.expect("native receiver page")
    }
    async fn ack(&mut self, page: OtapPdata, expected: CheckpointState) {
        let (_, ack) = next_ack(AckMsg::new(page)).expect("actual ACK subscription");
        self.send(NodeControlMsg::Ack(ack)).await;
        let store = self.store.clone();
        // Poll the actual durable state, not elapsed time as a substitute for a commit.
        tokio::time::timeout(GUARD, async {
            loop {
                let store = store.clone();
                let actual = self
                    .files
                    .run::<_, MySqlWorkerError>(&MySqlOperation::new(GUARD).unwrap(), move |_| {
                        Box::pin(async move { Ok(store.read().expect("committed state")) })
                    })
                    .await
                    .expect("checkpoint read joined");
                if actual == Some(expected.clone()) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("matching ACK commits the emitted cursor");
    }
    async fn stop(&mut self) {
        if self.stopped {
            return;
        }
        if !self.state.borrow().joined {
            self.send(NodeControlMsg::Shutdown {
                deadline: Instant::now() + Duration::from_secs(30),
                reason: "native conformance complete".into(),
            })
            .await;
        }
        assert!(
            self.ctx.recv().await.is_err(),
            "no unexpected or partial page at shutdown"
        );
        assert!(
            self.state.borrow().joined,
            "native owner joined before release"
        );
        self.stopped = true;
    }
}

fn setup(mode: &str) -> (Metadata, tempfile::TempDir, Value) {
    otel_arrow_dfe_otap::crypto::ensure_crypto_provider();
    let metadata = Metadata::load();
    let directory = tempfile::tempdir().expect("unique source directory");
    let mut input = configured(&metadata, mode, directory.path());
    input["source_id"] = json!("native-conformance");
    input["query"]["max_rows_per_poll"] = json!(2);
    input["query"]["catch_up"]["max_duration"] = json!("60s");
    input["checkpoint"]["nack_backoff"] = json!("1ms");
    (metadata, directory, input)
}

fn run(
    metadata: &Metadata,
    directory: &Path,
    input: Value,
    hard: bool,
    incompatible: bool,
    action: impl for<'a> FnOnce(&'a mut Harness) -> LocalBoxFuture<'a, ()> + 'static,
) -> (CheckpointStore, Observations) {
    let provider = metadata.credentials(); // Read credential files before entering the pipeline.
    let credentials = provider.calls.clone();
    let adapter = Owned::new(input, provider);
    let query = adapter.plan().query().clone();
    let store = CheckpointStore::new(
        directory,
        "group",
        "pipeline",
        "mysql-conformance",
        adapter.config().source_id(),
        adapter.plan().config_fingerprint().into(),
    );
    let source = SourceBinding::acquire(store.clone()).expect("exclusive real binding");
    let process = MemoryPressureState::default();
    process.configure(MemoryPressureBehaviorConfig {
        mode: MemoryLimiterMode::Enforce,
        retry_after_secs: 1,
        fail_readiness_on_hard: true,
    });
    if hard {
        process.set_level_for_tests(MemoryPressureLevel::Hard);
    }
    let admission = LocalReceiverAdmissionState::from_process_state(&process);
    let state = Rc::new(RefCell::new(Observations::default()));
    let (sender, events) = mpsc::channel(32);
    let pipeline = create_test_pipeline_context();
    let receiver = DatabaseReceiver::new(
        Observed {
            inner: adapter,
            state: state.clone(),
            events: sender,
        },
        query,
        source,
        Duration::from_millis(1),
        3,
        admission.clone(),
        Some(DatabaseReceiverMetrics::register(&pipeline)),
    );
    let runtime = TestRuntime::<OtapPdata>::new();
    let wrapper = ReceiverWrapper::local(
        BoundedReceiver {
            inner: receiver,
            incompatible,
        },
        test_node(runtime.config().name.clone()),
        Arc::new(NodeUserConfig::new_receiver_config(
            "urn:otel:receiver:mysql_conformance_test",
        )),
        runtime.config(),
    );
    let observed = state.clone();
    let checkpoint = store.clone();
    let (pause, paused) = mpsc::channel(1);
    // Thread-local dispatch isolates parallel tests; the subscriber records no diagnostic data.
    tracing::subscriber::with_default(
        tracing_subscriber::registry().with(PauseSignal(pause)),
        || {
            runtime
                .set_receiver(wrapper)
                .run_test(|_| async {})
                .run_validation_concurrent(move |ctx| async move {
                    let mut h = Harness {
                        ctx,
                        store: checkpoint,
                        files: FileWorker::new(),
                        events,
                        state: observed,
                        paused,
                        credentials,
                        admission,
                        stopped: false,
                    };
                    // Assertion failures still signal shutdown, drain the receiver and join owned helpers.
                    let result = AssertUnwindSafe(tokio::time::timeout(GUARD, action(&mut h)))
                        .catch_unwind()
                        .await;
                    h.stop().await;
                    h.files.shutdown().await.expect("filesystem helper joined");
                    match result {
                        Ok(result) => result.expect("bounded native/controller handoffs"),
                        Err(panic) => std::panic::resume_unwind(panic),
                    }
                })
        },
    );
    let observations = state.borrow().clone();
    assert!(observations.joined);
    drop(SourceBinding::acquire(store.clone()).expect("reacquisition after all native cleanup"));
    (store, observations)
}

fn scalar(value: i64) -> Cursor {
    Cursor::Scalar(ScalarValue::Int64(value))
}

fn saved(revision: u64, cursor: Cursor) -> CheckpointState {
    CheckpointState { revision, cursor }
}

fn records(page: &OtapPdata) -> Vec<KeyValueList> {
    let view = page
        .payload_ref()
        .encoded_view()
        .expect("encoded native logs");
    assert_eq!(view.encoding(), &PdataEncoding::OTLP);
    assert_eq!(view.signal_type(), SignalType::Logs);
    let logs = LogsData::decode(view.bytes()).expect("OTLP log structure");
    let resource = logs.resource_logs[0].resource.as_ref().unwrap();
    assert!(
        resource
            .attributes
            .iter()
            .any(|field| field.key == "db.system.name"
                && field.value.as_ref().and_then(|v| v.value.as_ref())
                    == Some(&any_value::Value::StringValue("mysql".into())))
    );
    logs.resource_logs
        .into_iter()
        .flat_map(|r| r.scope_logs)
        .flat_map(|s| s.log_records)
        .map(|record| {
            assert!(record.time_unix_nano > 0 && record.observed_time_unix_nano > 0);
            let Some(any_value::Value::KvlistValue(body)) = record.body.and_then(|v| v.value)
            else {
                panic!("structured native row");
            };
            body
        })
        .collect()
}

fn field<'a>(row: &'a KeyValueList, name: &str) -> Option<&'a any_value::Value> {
    row.values
        .iter()
        .find(|v| v.key == name)
        .expect("projected field")
        .value
        .as_ref()
        .and_then(|v| v.value.as_ref())
}

fn assert_rows(page: &OtapPdata, expected: &[(i64, &str)]) {
    let rows = records(page);
    assert_eq!(rows.len(), expected.len());
    for (row, (id, payload)) in rows.iter().zip(expected) {
        assert!(
            field(row, "event_id") == Some(&any_value::Value::IntValue(*id)),
            "exact signed cursor"
        );
        assert!(
            field(row, "payload") == Some(&any_value::Value::StringValue((*payload).into())),
            "native payload preserved"
        );
    }
}

fn measured(metadata: &Metadata, input: Value) -> (u64, u64) {
    let mut adapter = Owned::new(input, metadata.credentials());
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let query = validate(&mut adapter).await;
            let page = execute(&mut adapter, &query).await;
            let normalized = page_bytes(&page);
            let encoded = encode_page(
                page,
                DatabaseSystem::MySql,
                adapter.config().source_id(),
                query.output(),
                1_800_000_000_000_000_000,
                u64::MAX,
            )
            .unwrap()
            .unwrap()
            .encoded_bytes as u64;
            adapter
                .shutdown()
                .await
                .expect("calibration native owner joined");
            (normalized, encoded)
        })
}

async fn wait_executing(observer: &mut Owned, connection: u32) {
    tokio::time::timeout(GUARD, async {
        loop {
            let active = observer.session.as_mut().unwrap()
                .run::<_, MySqlSessionError>(&MySqlOperation::new(GUARD).unwrap(), move |conn| {
                    Box::pin(async move {
                        let mut rows = conn.exec_iter(
                            "SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE ID = ? AND COMMAND = 'Execute' AND INFO LIKE CONCAT(?, '%')",
                            (connection, SLOW_QUERY),
                        ).await?;
                        let row = rows.next().await?.ok_or(MySqlSessionError::Protocol)?;
                        let (count,): (u64,) = mysql_async::from_row_opt(row)
                            .map_err(|_| MySqlSessionError::Protocol)?;
                        assert!(rows.next().await?.is_none() && rows.is_empty());
                        rows.drop_result().await?;
                        Ok(count == 1)
                    })
                }).await.expect("native command observation");
            if active { break; }
            // Poll only the real server state; elapsed time never implies query readiness.
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }).await.expect("actual prepared command observed before cancellation");
}

/// Scenario: A real snapshot includes duplicate rows and NULLs, then is retried after NACK.
/// Guarantees: Whole OTLP snapshots preserve the multiset and advance only the matching ACK revision.
#[test]
#[ignore = "requires MYSQL_FIXTURE_METADATA within an owned TLS fixture lifetime"]
fn mysql_native_controller_snapshot() {
    let (metadata, directory, mut input) = setup("snapshot");
    input["query"]["max_rows_per_poll"] = json!(3);
    let (store, state) = run(&metadata, directory.path(), input, false, false, |h| {
        Box::pin(async move {
            for retry in [true, false] {
                let page = h.page().await;
                let rows = records(&page);
                assert_eq!(rows.len(), 3);
                assert_eq!(rows.iter().filter(|row| field(row, "label").is_none()
                && field(row, "value").is_none()).count(), 1);
                assert_eq!(
                    rows.iter()
                        .filter(|row| field(row, "label")
                            == Some(&any_value::Value::StringValue("duplicate".into()))
                            && field(row, "value") == Some(&any_value::Value::IntValue(7)))
                        .count(),
                    2
                );
                h.checkpoint(None).await;
                if retry {
                    let (_, nack) = next_nack(NackMsg::new("replay", page)).unwrap();
                    h.send(NodeControlMsg::Nack(nack)).await;
                } else {
                    h.ack(page, saved(1, Cursor::Snapshot)).await;
                }
            }
        })
    });
    assert_eq!(state.executions, 2);
    assert!(store.read().unwrap() == Some(saved(1, Cursor::Snapshot)));
}

/// Scenario: Complete native snapshots cross row, normalized-capacity and exact encoded-byte ceilings.
/// Guarantees: Each overflow emits/checkpoints nothing; the exact encoded boundary admits the full snapshot.
#[test]
#[ignore = "requires MYSQL_FIXTURE_METADATA within an owned TLS fixture lifetime"]
fn mysql_native_controller_snapshot_limits() {
    let (metadata, directory, mut input) = setup("snapshot");
    input["source_id"] = json!("s".repeat(256));
    input["query"]["max_rows_per_poll"] = json!(3);
    let (normalized, encoded) = measured(&metadata, input.clone());
    assert!(
        encoded > normalized,
        "independent encoder ceiling must be reached after native admission"
    );
    for (rows, bytes, expected) in [
        (2, 65536, Outcome::Limit),
        (3, normalized - 1, Outcome::Limit),
        (3, encoded - 1, Outcome::Success),
    ] {
        input["query"]["max_rows_per_poll"] = json!(rows);
        input["query"]["max_batch_bytes"] = json!(bytes);
        let (store, _) = run(
            &metadata,
            directory.path(),
            input.clone(),
            false,
            false,
            move |h| {
                Box::pin(async move {
                    assert_eq!(h.event(Event::Executed).await, expected);
                    if expected == Outcome::Success {
                        assert_eq!(h.state.borrow().rows, 3);
                    }
                    h.paused
                        .recv()
                        .await
                        .expect("actual source pause after native/encoded overflow");
                    h.barrier().await;
                    h.checkpoint(None).await;
                })
            },
        );
        assert!(store.read().unwrap().is_none());
    }
    input["query"]["max_batch_bytes"] = json!(encoded);
    let _ = run(&metadata, directory.path(), input, false, false, move |h| {
        Box::pin(async move {
            let page = h.page().await;
            assert_eq!(records(&page).len(), 3);
            assert_eq!(
                page.payload_ref().encoded_view().unwrap().bytes().len() as u64,
                encoded
            );
            h.ack(page, saved(1, Cursor::Snapshot)).await;
        })
    });
}

/// Scenario: Scalar pages receive wrong-generation/batch feedback, matching ACK, NACK, then clean restart.
/// Guarantees: Probes and stale ACKs cannot commit; replay/restart use durable progress and reject incompatible state.
#[test]
#[ignore = "requires MYSQL_FIXTURE_METADATA within an owned TLS fixture lifetime"]
fn mysql_native_controller_scalar_restart() {
    let (metadata, directory, input) = setup("scalar");
    let (store, _) = run(
        &metadata,
        directory.path(),
        input.clone(),
        false,
        false,
        |h| {
            Box::pin(async move {
                let page = h.page().await;
                assert_rows(&page, &[(-1, "negative"), (0, "zero")]);
                h.checkpoint(None).await;
                let (_, ack) = next_ack(AckMsg::new(page.clone())).unwrap();
                for index in [0, 1] {
                    let mut wrong = ack.clone();
                    wrong.unwind.route.calldata[index] =
                        Context8u8::from(u64::from(wrong.unwind.route.calldata[index]) + 1);
                    let (_, mut nack) =
                        next_nack(NackMsg::new_permanent("mismatched", page.clone())).unwrap();
                    nack.unwind.route.calldata = wrong.unwind.route.calldata.clone();
                    h.send(NodeControlMsg::Ack(wrong)).await;
                    h.send(NodeControlMsg::Nack(nack)).await;
                }
                h.barrier().await;
                h.checkpoint(None).await;
                assert_eq!(
                    h.state.borrow().executions,
                    1,
                    "pending delivery bounds native work"
                );
                h.ack(page, saved(1, scalar(0))).await;
                let attempted = h.page().await;
                assert_rows(&attempted, &[(1, "positive"), (i64::MAX, "maximum")]);
                let (_, stale) = next_ack(AckMsg::new(attempted.clone())).unwrap();
                let (_, nack) = next_nack(NackMsg::new("replay", attempted)).unwrap();
                h.send(NodeControlMsg::Nack(nack)).await;
                h.send(NodeControlMsg::Ack(stale)).await;
                let replay = h.page().await;
                assert_rows(&replay, &[(1, "positive"), (i64::MAX, "maximum")]);
                h.checkpoint(Some(saved(1, scalar(0)))).await;
                assert!(
                    h.state.borrow().input == Some(scalar(0)),
                    "NACK uses committed, not attempted cursor"
                );
                // Leave the replay unacknowledged, then join before another source acquisition.
            })
        },
    );
    assert!(store.read().unwrap() == Some(saved(1, scalar(0))));
    let (store, _) = run(
        &metadata,
        directory.path(),
        input.clone(),
        false,
        false,
        |h| {
            Box::pin(async move {
                let resumed = h.page().await;
                assert_rows(&resumed, &[(1, "positive"), (i64::MAX, "maximum")]);
                h.checkpoint(Some(saved(1, scalar(0)))).await;
                h.ack(resumed, saved(2, scalar(i64::MAX))).await;
            })
        },
    );
    assert!(store.read().unwrap() == Some(saved(2, scalar(i64::MAX))));
    let mut changed = input;
    // Operational page tuning is compatible; changing the projected schema is not.
    changed["query"]["statement"] = json!(
        "SELECT event_id, payload AS renamed_payload FROM scalar_events WHERE event_id > :id ORDER BY event_id"
    );
    let (incompatible, observed) = run(&metadata, directory.path(), changed, false, true, |h| {
        Box::pin(async move {
            assert!(
                h.ctx.recv().await.is_err(),
                "checkpoint rejection completes without output"
            );
            h.stopped = true;
            assert_eq!(h.credentials.get(), 0);
        })
    });
    assert_eq!(observed.validations, 0);
    assert!(matches!(
        incompatible.read(),
        Err(CheckpointError::FingerprintMismatch { .. })
    ));
    assert!(store.read().unwrap() == Some(saved(2, scalar(i64::MAX))));
}

/// Scenario: Downstream permanently rejects a native page after an earlier page was committed.
/// Guarantees: Default NACK policy pauses without skipping data; stale ACK and pressure recovery cannot restart polling.
#[test]
#[ignore = "requires MYSQL_FIXTURE_METADATA within an owned TLS fixture lifetime"]
fn mysql_native_controller_permanent_nack() {
    let (metadata, directory, input) = setup("scalar");
    let (store, observed) = run(&metadata, directory.path(), input, false, false, |h| {
        Box::pin(async move {
            let first = h.page().await;
            assert_rows(&first, &[(-1, "negative"), (0, "zero")]);
            h.ack(first, saved(1, scalar(0))).await;
            let rejected = h.page().await;
            assert_rows(&rejected, &[(1, "positive"), (i64::MAX, "maximum")]);
            let (_, stale) = next_ack(AckMsg::new(rejected.clone())).unwrap();
            let (_, nack) =
                next_nack(NackMsg::new_permanent("downstream rejection", rejected)).unwrap();
            h.send(NodeControlMsg::Nack(nack)).await;
            h.paused
                .recv()
                .await
                .expect("default permanent rejection pauses this source");
            h.send(NodeControlMsg::Ack(stale)).await;
            for generation in [1, 3] {
                h.pressure(generation, MemoryPressureLevel::Hard).await;
                h.pressure(generation + 1, MemoryPressureLevel::Normal)
                    .await;
                h.send(NodeControlMsg::TimerTick {}).await;
                h.barrier().await;
                h.checkpoint(Some(saved(1, scalar(0)))).await;
                assert_eq!(h.state.borrow().executions, 2);
                assert_eq!(h.credentials.get(), 1);
                assert!(!h.state.borrow().joined);
            }
        })
    });
    assert_eq!(
        observed.outcome,
        Outcome::Success,
        "rejection is downstream, not a native error"
    );
    assert!(store.read().unwrap() == Some(saved(1, scalar(0))));
}

/// Scenario: Real scalar/composite pages cross small row and normalized-byte limits, including timestamp ties.
/// Guarantees: Native probes never emit/commit, exact timestamp/int64 payloads survive, and all rows remain reachable.
#[test]
#[ignore = "requires MYSQL_FIXTURE_METADATA within an owned TLS fixture lifetime"]
fn mysql_native_controller_byte_progression() {
    for (mode, byte_limited) in [("scalar", true), ("composite", false), ("composite", true)] {
        let (metadata, directory, mut input) = setup(mode);
        let budget = if byte_limited {
            input["query"]["statement"] =
                json!(input["query"]["statement"].as_str().unwrap().replace(
                    ", payload FROM",
                    ", payload, REPEAT('x', 2048) AS padding FROM"
                ));
            input["query"]["max_rows_per_poll"] = json!(1);
            let (one_row, _) = measured(&metadata, input.clone());
            input["query"]["max_rows_per_poll"] = json!(4);
            // Covers fixture text-length variation, never a second padded row.
            one_row + 128
        } else {
            65536
        };
        input["query"]["max_batch_bytes"] = json!(budget);
        let _ = run(&metadata, directory.path(), input, false, false, move |h| {
            Box::pin(async move {
                let expected = if mode == "scalar" {
                    vec![
                        (-1, "negative", ""),
                        (0, "zero", ""),
                        (1, "positive", ""),
                        (i64::MAX, "maximum", ""),
                    ]
                } else {
                    vec![
                        (-1, "tie-negative", "2026-10-05T00:00:01.000000Z"),
                        (0, "tie-zero", "2026-10-05T00:00:01.000000Z"),
                        (1, "tie-positive", "2026-10-05T00:00:01.000000Z"),
                        (2, "next-microsecond", "2026-10-05T00:00:01.000001Z"),
                        (3, "next-second", "2026-10-05T00:00:02.123456Z"),
                    ]
                };
                let mut committed = None;
                for (index, chunk) in expected
                    .chunks(if byte_limited { 1 } else { 2 })
                    .enumerate()
                {
                    let page = h.page().await;
                    let values = chunk
                        .iter()
                        .map(|(id, payload, _)| (*id, *payload))
                        .collect::<Vec<_>>();
                    assert_rows(&page, &values);
                    let rows = records(&page);
                    assert!(
                        page.payload_ref().encoded_view().unwrap().bytes().len() as u64 <= budget
                    );
                    assert_eq!(
                        h.state.borrow().rows,
                        chunk.len(),
                        "native admission, not only encoded truncation"
                    );
                    for (row, (_, _, timestamp)) in rows.iter().zip(chunk) {
                        if byte_limited {
                            assert!(
                                field(row, "padding")
                                    == Some(&any_value::Value::StringValue("x".repeat(2048)))
                            );
                        }
                        if mode == "composite" {
                            assert!(
                                field(row, "event_ts")
                                    == Some(&any_value::Value::StringValue((*timestamp).into()))
                            );
                        }
                    }
                    let (id, _, timestamp) = chunk.last().unwrap();
                    let cursor = if mode == "scalar" {
                        scalar(*id)
                    } else {
                        Cursor::composite((*timestamp).into(), *id)
                    };
                    h.checkpoint(committed.clone()).await;
                    let next = saved(index as u64 + 1, cursor);
                    h.ack(page, next.clone()).await;
                    committed = Some(next);
                }
            })
        });
    }
}

/// Scenario: The native scalar page fits but the shared encoder admits only a strict prefix.
/// Guarantees: The durable cursor follows the last encoded row, not the adapter tail, with no loss on continuation.
#[test]
#[ignore = "requires MYSQL_FIXTURE_METADATA within an owned TLS fixture lifetime"]
fn mysql_native_controller_encoded_prefix() {
    let (metadata, directory, mut input) = setup("scalar");
    input["source_id"] = json!("s".repeat(256));
    input["query"]["max_rows_per_poll"] = json!(1);
    let (_, encoded) = measured(&metadata, input.clone());
    input["query"]["max_rows_per_poll"] = json!(4);
    input["query"]["max_batch_bytes"] = json!(encoded);
    let _ = run(&metadata, directory.path(), input, false, false, move |h| {
        Box::pin(async move {
            let mut committed = None;
            for (index, (id, text)) in [
                (-1, "negative"),
                (0, "zero"),
                (1, "positive"),
                (i64::MAX, "maximum"),
            ]
            .into_iter()
            .enumerate()
            {
                let page = h.page().await;
                assert_rows(&page, &[(id, text)]);
                if index == 0 {
                    assert!(
                        h.state.borrow().rows > 1,
                        "encoder, not normalized admission, narrows the prefix"
                    );
                    assert!(h.state.borrow().last_row != Some(scalar(id)));
                    assert_eq!(
                        page.payload_ref().encoded_view().unwrap().bytes().len() as u64,
                        encoded
                    );
                }
                h.checkpoint(committed.clone()).await;
                let next = saved(index as u64 + 1, scalar(id));
                h.ack(page, next.clone()).await;
                committed = Some(next);
            }
        })
    });
}

/// Scenario: A real initial unsupported native column and a real slow SELECT fail permanently.
/// Guarantees: Preparation/execution pause with unchanged state and held lease; controls do not cause another attempt.
#[test]
#[ignore = "requires MYSQL_FIXTURE_METADATA within an owned TLS fixture lifetime"]
fn mysql_native_controller_permanent_and_timeout() {
    for initial in [true, false] {
        let (metadata, directory, mut input) = setup("snapshot");
        input["query"]["statement"] = if initial {
            json!("SELECT geometry_value FROM invalid_values")
        } else {
            json!(SLOW_QUERY)
        };
        input["query"]["timeout"] = json!("10s");
        let (store, observed) = run(&metadata, directory.path(), input, false, false, move |h| {
            Box::pin(async move {
                assert_eq!(
                    h.event(if initial {
                        Event::Validated
                    } else {
                        Event::Executed
                    })
                    .await,
                    if initial {
                        Outcome::Unsupported
                    } else {
                        Outcome::Deadline
                    }
                );
                h.paused
                    .recv()
                    .await
                    .expect("source-local native failure pauses the controller");
                h.checkpoint(None).await;
                for generation in [1, 3] {
                    h.pressure(generation, MemoryPressureLevel::Hard).await;
                    h.pressure(generation + 1, MemoryPressureLevel::Normal)
                        .await;
                    h.send(NodeControlMsg::TimerTick {}).await;
                    h.barrier().await;
                    assert_eq!(h.state.borrow().validations, 1);
                    assert_eq!(h.state.borrow().executions, usize::from(!initial));
                    assert_eq!(h.state.borrow().reconnects, 0);
                    assert!(
                        !h.state.borrow().joined,
                        "paused receiver still owns its source"
                    );
                }
            })
        });
        assert_eq!(
            observed.outcome,
            if initial {
                Outcome::Unsupported
            } else {
                Outcome::Deadline
            }
        );
        assert!(store.read().unwrap().is_none());
    }
}

/// Scenario: Shutdown arrives after PROCESSLIST observes the actual adapter's expensive SELECT command.
/// Guarantees: Native cancellation joins locally, emits/commits nothing and releases ownership without claiming remote completion.
#[test]
#[ignore = "requires MYSQL_FIXTURE_METADATA within an owned TLS fixture lifetime"]
fn mysql_native_controller_cancellation() {
    let (metadata, directory, mut input) = setup("snapshot");
    let mut observer = Owned::new(input.clone(), metadata.credentials());
    input["query"]["statement"] = json!(SLOW_QUERY);
    input["query"]["timeout"] = json!("90s");
    let (store, observed) = run(&metadata, directory.path(), input, false, false, move |h| {
        Box::pin(async move {
            let _ = validate(&mut observer).await;
            assert_eq!(h.event(Event::Executing).await, Outcome::Success);
            let connection = h.state.borrow().connection;
            wait_executing(&mut observer, connection).await;
            h.barrier().await;
            h.checkpoint(None).await;
            h.stop().await;
            observer
                .shutdown()
                .await
                .expect("independent observer joined");
        })
    });
    assert_eq!(observed.outcome, Outcome::Cancelled);
    assert!(store.read().unwrap().is_none());
}

/// Scenario: Enforced process pressure blocks startup and a later pending-ACK page is pressured.
/// Guarantees: No connection starts under pressure, one page bounds pending work, and stale recovery cannot reopen admission.
#[test]
#[ignore = "requires MYSQL_FIXTURE_METADATA within an owned TLS fixture lifetime"]
fn mysql_native_controller_pressure() {
    let (metadata, directory, mut input) = setup("scalar");
    input["query"]["interval"] = json!("1ms");
    let (store, _) = run(&metadata, directory.path(), input, true, false, |h| {
        Box::pin(async move {
            h.barrier().await;
            assert_eq!(h.credentials.get(), 0);
            assert_eq!(h.state.borrow().validations, 0);
            h.checkpoint(None).await;
            h.pressure(1, MemoryPressureLevel::Normal).await;
            let page = h.page().await;
            assert_rows(&page, &[(-1, "negative"), (0, "zero")]);
            h.barrier().await;
            assert_eq!(h.state.borrow().executions, 1);
            h.pressure(3, MemoryPressureLevel::Hard).await;
            h.pressure(2, MemoryPressureLevel::Normal).await;
            assert!(h.admission.should_shed_ingress());
            h.ack(page, saved(1, scalar(0))).await;
            h.barrier().await;
            h.checkpoint(Some(saved(1, scalar(0)))).await;
            assert_eq!(h.state.borrow().executions, 1);
            h.pressure(4, MemoryPressureLevel::Normal).await;
            let page = h.page().await;
            assert_rows(&page, &[(1, "positive"), (i64::MAX, "maximum")]);
            assert!(h.state.borrow().input == Some(scalar(0)));
        })
    });
    assert!(store.read().unwrap() == Some(saved(1, scalar(0))));
}

/// Scenario: A transparent owned loopback relay severs a real verified-TLS connection with uncommitted work.
/// Guarantees: Actual availability failure reconnects, reacquires credentials, validates fresh metadata and replays only committed progress.
#[test]
#[ignore = "requires MYSQL_FIXTURE_METADATA within an owned TLS fixture lifetime"]
fn mysql_native_controller_reconnect() {
    let (metadata, directory, mut input) = setup("scalar");
    input["query"]["max_rows_per_poll"] = json!(1);
    let relay = relay::Relay::new(&metadata.config());
    input["connection"]["port"] = json!(relay.port());
    let (store, observed) = run(&metadata, directory.path(), input, false, false, move |h| {
        Box::pin(async move {
            let (commands, requests) = mpsc::channel(1);
            let (connections, ()) = tokio::join!(relay.run(requests), async {
                let first = h.page().await;
                assert_rows(&first, &[(-1, "negative")]);
                let original = h.state.borrow().connection;
                h.ack(first, saved(1, scalar(-1))).await;
                let pending = h.page().await;
                assert_rows(&pending, &[(0, "zero")]);
                let (closed, completion) = tokio::sync::oneshot::channel();
                commands.send(relay::Command::Cut(closed)).await.unwrap();
                completion.await.expect("both owned TCP halves closed");
                let (_, nack) =
                    next_nack(NackMsg::new("replay after observed disconnect", pending)).unwrap();
                h.send(NodeControlMsg::Nack(nack)).await;
                while h.event(Event::Executed).await != Outcome::Unavailable {}
                h.checkpoint(Some(saved(1, scalar(-1)))).await;
                let replay = h.page().await;
                assert_rows(&replay, &[(0, "zero")]);
                assert_eq!(h.credentials.get(), 2);
                assert_eq!(h.state.borrow().validations, 2);
                assert_eq!(h.state.borrow().reconnects, 1);
                assert_ne!(h.state.borrow().connection, original);
                assert!(h.state.borrow().input == Some(scalar(-1)));
                h.checkpoint(Some(saved(1, scalar(-1)))).await;
                h.ack(replay, saved(2, scalar(0))).await;
                let next = h.page().await;
                assert_rows(&next, &[(1, "positive")]);
                h.stop().await;
                commands.send(relay::Command::Stop).await.unwrap();
            });
            assert_eq!(connections, 2, "one failed connection and one replacement");
        })
    });
    assert_eq!(observed.reconnects, 1);
    assert!(store.read().unwrap() == Some(saved(2, scalar(0))));
}

/// Scenario: Native unsigned, decimal and JSON values exceed the precision of ordinary OTLP numeric scalars.
/// Guarantees: Structured output retains exact text, binary and NULL representations without lossy numeric conversion.
#[test]
#[ignore = "requires MYSQL_FIXTURE_METADATA within an owned TLS fixture lifetime"]
fn mysql_native_controller_exact_values() {
    let (metadata, directory, mut input) = setup("snapshot");
    input["query"]["statement"] = json!(
        "SELECT signed_value, unsigned_value, decimal_value, json_value, binary_value, null_value FROM exact_types"
    );
    let _ = run(&metadata, directory.path(), input, false, false, |h| {
        Box::pin(async move {
            let page = h.page().await;
            let rows = records(&page);
            assert_eq!(rows.len(), 1);
            let row = &rows[0];
            assert!(field(row, "signed_value") == Some(&any_value::Value::IntValue(i64::MIN)));
            for (name, text) in [
                ("unsigned_value", "18446744073709551615"),
                (
                    "decimal_value",
                    "12345678901234567890123456789012345.123456789012345678901234567890",
                ),
            ] {
                assert!(field(row, name) == Some(&any_value::Value::StringValue(text.into())));
            }
            let Some(any_value::Value::StringValue(json)) = field(row, "json_value") else {
                panic!("JSON retains exact text");
            };
            let actual: Value = serde_json::from_str(json).expect("preserved JSON document");
            assert!(
                actual
                    == json!({
                        "wide": u64::MAX, "decimal": "0.12345678901234567890"
                    }),
                "JSON numeric kind and precision are preserved"
            );
            assert!(
                field(row, "binary_value")
                    == Some(&any_value::Value::BytesValue(vec![0, 255, 128, 10]))
            );
            assert!(field(row, "null_value").is_none());
            h.checkpoint(None).await;
            h.ack(page, saved(1, Cursor::Snapshot)).await;
        })
    });
}
