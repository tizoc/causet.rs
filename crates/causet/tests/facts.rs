//! Facts: what a component's reducer is told of the rest of the application.
//! The slot computes them from the parent's State, for each admitted Action
//! on every route, just before the reducer runs.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{Arc, Mutex};

use causet::hosting::EventBus;
use causet::observers::{
    BugLog, BugReport, Execution, FactsInfo, FaultInfo, InlineCall, MessageView, Observer, Phase,
    RefusedBy, TraceLog,
};
use causet::*;

/// The parent's `limit`, and what the Action asked. Not `Clone`: a reducer
/// gets its own.
#[derive(Debug, PartialEq, Eq)]
struct Limits {
    limit: u32,
    asked: u32,
}

#[derive(Debug, Default)]
struct WorkerState {
    /// The facts each reducer read, in order.
    seen: Vec<Limits>,
}

#[derive(Debug, Action)]
#[causet(type = "worker.action")]
enum WorkerAction {
    Take(u32),
    /// Raises the limit through its Output, then queues a `Take` for itself.
    TakeAfterRaise(u32),
    /// Its Effect dispatches a `Take`.
    TakeFromEffect(u32),
    Refused,
    /// The slot's facts function reports a bug, or panics.
    BadFacts,
    PanickingFacts,
    /// The reducer asks for its facts again.
    TakeTwice,
}

#[derive(Debug, Effect)]
#[causet(type = "worker.effect")]
struct TakeEffect(u32);

#[derive(Debug, Event)]
#[causet(type = "worker.asked")]
struct Asked(u32);

#[derive(Debug, Output)]
#[causet(type = "worker.output")]
struct Raise;

struct Worker;

impl Reads for Worker {
    type Facts = Limits;
}

impl Component for Worker {
    type State = WorkerState;
    type Service = ();
    type Action = WorkerAction;
    type Effect = TakeEffect;
    type Output = Raise;

    fn is_enabled(_: &WorkerState, action: &WorkerAction, _: Timestamp) -> bool {
        !matches!(action, WorkerAction::Refused)
    }

    fn reduce(mut ctx: ComponentContext<'_, Self>, action: WorkerAction, _: &ActionMeta) {
        let facts = ctx.take_facts();
        if let WorkerAction::TakeTwice = action {
            ctx.take_facts();
        }
        ctx.state_mut().seen.push(facts);
        let mut out = ctx.into_emitter();
        match action {
            WorkerAction::TakeAfterRaise(n) => {
                out.emit_output(Raise);
                out.emit_action(WorkerAction::Take(n));
            }
            WorkerAction::TakeFromEffect(n) => out.emit_effect(TakeEffect(n)),
            _ => {}
        }
    }

    fn handle(mut ctx: EffectContext<'_, Self>, TakeEffect(n): TakeEffect, _: &EffectMeta) {
        ctx.dispatch(WorkerAction::Take(n));
    }

    fn register(r: &mut ComponentRegistry<'_, Self>) {
        r.facts();
        r.event::<Asked>();
    }
}

impl Adapts<Asked> for Worker {
    fn adapt(Asked(n): Asked, port: &mut ActionPort<'_, Self>) {
        port.emit_action(WorkerAction::Take(n));
    }
}

#[derive(Debug, Default)]
struct AppState {
    limit: u32,
    worker: WorkerState,
    /// Absent until created.
    spare: Option<WorkerState>,
    /// An inline call the reducer caught a panic of.
    caught: bool,
}

#[derive(Debug, Action)]
#[causet(type = "app.action")]
enum AppAction {
    Raise,
    /// Raises the limit, then calls the worker inline.
    RaiseAndCall(u32),
    /// Queues a call to the worker, with the limit raised in between.
    Send(u32),
    /// Calls the worker inline with an Action whose facts go wrong.
    CallBad,
    CallPanicking,
    /// As `CallPanicking`, and carries on.
    CatchPanicking,
}

struct App;
const WORKER: Child<App, Worker> = Child::new("worker");
const SPARE: Child<App, Worker> = Child::new("spare");

fn limits(app: &AppState, action: &WorkerAction, _: Timestamp) -> Limits {
    let asked = match action {
        WorkerAction::Take(n)
        | WorkerAction::TakeAfterRaise(n)
        | WorkerAction::TakeFromEffect(n) => *n,
        WorkerAction::Refused => panic!("facts computed for a refused Action"),
        WorkerAction::BadFacts => {
            bug_condition!("odd facts");
            0
        }
        WorkerAction::PanickingFacts => panic!("no facts"),
        WorkerAction::TakeTwice => 0,
    };
    Limits {
        limit: app.limit,
        asked,
    }
}

impl Component for App {
    type State = AppState;
    type Action = AppAction;
    type Output = Never;
    no_effects!();

    fn reduce(mut ctx: ComponentContext<'_, Self>, action: AppAction, _: &ActionMeta) {
        match action {
            AppAction::Raise => ctx.state_mut().limit += 1,
            AppAction::RaiseAndCall(n) => {
                ctx.state_mut().limit += 1;
                let called = ctx.reduce_child(WORKER, WorkerAction::Take(n));
                assert_eq!(called, ChildOutcome::Reduced);
                let refused = ctx.reduce_child(WORKER, WorkerAction::Refused);
                assert_eq!(refused, ChildOutcome::Refused);
            }
            AppAction::Send(n) => {
                let mut out = ctx.into_emitter();
                out.emit_action(AppAction::Raise);
                out.to_child(WORKER, WorkerAction::Take(n));
            }
            AppAction::CallBad => {
                ctx.reduce_child(WORKER, WorkerAction::BadFacts);
            }
            AppAction::CallPanicking => {
                ctx.reduce_child(WORKER, WorkerAction::PanickingFacts);
            }
            AppAction::CatchPanicking => {
                let call = || ctx.reduce_child(WORKER, WorkerAction::PanickingFacts);
                let caught = catch_unwind(AssertUnwindSafe(call)).is_err();
                ctx.state_mut().caught = caught;
            }
        }
    }

    fn register(r: &mut ComponentRegistry<'_, Self>) {
        r.child(WORKER, lens!(AppState => worker))
            .service(Lens::identity())
            .facts(limits)
            .on_output(|_, Raise, port| port.emit_action(AppAction::Raise))
            .bind();
        r.child(SPARE, lens!(AppState => spare?))
            .service(Lens::identity())
            .facts(limits)
            .on_output(|_, Raise, port| port.emit_action(AppAction::Raise))
            .bind();
    }
}

struct Fixture {
    store: Store<AppState, ()>,
    sink: EventSink,
    app: Mount<App>,
    worker: Mount<Worker>,
}

fn fixture() -> Fixture {
    let options = StoreOptions::with_clock(ManualClock::new(1_000));
    let (store, sink) = Store::start::<App>(AppState::default(), (), options).unwrap();
    Fixture {
        app: store.mount(&root::<App>()).unwrap(),
        worker: store.mount(&root::<App>().child(WORKER)).unwrap(),
        store,
        sink,
    }
}

impl Fixture {
    fn worker(&mut self, action: WorkerAction) -> Result<DispatchOutcome, DispatchError> {
        self.store.dispatch_to(&self.worker, action)
    }

    fn app(&mut self, action: AppAction) {
        let outcome = self.store.dispatch_to(&self.app, action).unwrap();
        assert_eq!(outcome, DispatchOutcome::Executed);
    }

    /// The `(limit, asked)` each of the worker's reducers read.
    fn seen(&self) -> Vec<(u32, u32)> {
        let seen = &self.store.state().worker.seen;
        seen.iter().map(|l| (l.limit, l.asked)).collect()
    }
}

#[test]
fn every_route_reads_facts_computed_as_its_reducer_runs() {
    let mut f = fixture();
    f.worker(WorkerAction::Take(1)).unwrap(); // from outside
    f.app(AppAction::Send(2)); // queued by the parent, the limit raised since
    f.app(AppAction::RaiseAndCall(3)); // inline, after the parent's own change
    f.sink.try_send_to(&f.worker, Asked(4)).unwrap();
    f.store.drain_events(8).unwrap(); // adapted from an Event
    f.worker(WorkerAction::TakeFromEffect(5)).unwrap(); // from its Effect
    assert_eq!(f.seen(), [(0, 1), (1, 2), (2, 3), (2, 4), (2, 5), (2, 5)]);
}

#[test]
fn a_component_s_own_queued_action_reads_fresh_facts() {
    let mut f = fixture();
    f.worker(WorkerAction::TakeAfterRaise(7)).unwrap();
    // The Output raised the limit before the queued Action ran.
    assert_eq!(f.seen(), [(0, 7), (1, 7)]);
}

#[test]
fn no_facts_are_computed_for_a_refused_action() {
    let mut f = fixture();
    // `limits` panics on it.
    let outcome = f.worker(WorkerAction::Refused);
    assert_eq!(outcome, Ok(DispatchOutcome::Disabled));
}

#[test]
fn no_facts_are_computed_for_an_absent_child() {
    let mut f = fixture();
    let spare = f.store.mount(&root::<App>().child(SPARE)).unwrap();
    // Its facts would panic.
    let outcome = f.store.dispatch_to(&spare, WorkerAction::PanickingFacts);
    assert_eq!(outcome, Ok(DispatchOutcome::Disabled));
}

#[test]
fn a_root_guard_runs_before_the_facts() {
    let mut registry = Registry::<AppState, ()>::new();
    registry.root::<App>();
    registry.admit(root::<App>().child(WORKER), |app, _, _, _| app.limit > 0);
    let protocol = registry.freeze().unwrap();
    let (_sink, inbox) = EventBus::new(&protocol, 4);
    let options = StoreOptions::default();
    let mut store = Store::new(protocol, AppState::default(), (), inbox, options).unwrap();
    store.add_observer(TraceLog::new());
    let app = store.mount(&root::<App>()).unwrap();
    let worker = store.mount(&root::<App>().child(WORKER)).unwrap();

    let refused = store.dispatch_to(&worker, WorkerAction::PanickingFacts);
    assert_eq!(refused, Ok(DispatchOutcome::Disabled));
    let log = store.observer::<TraceLog>().unwrap();
    assert_eq!(log.refusals()[0].by, RefusedBy::RootGuard);

    store.dispatch_to(&app, AppAction::Raise).unwrap();
    store.dispatch_to(&worker, WorkerAction::Take(4)).unwrap();
    assert_eq!(
        store.state().worker.seen,
        [Limits { limit: 1, asked: 4 }],
        "admitted, and told"
    );
}

/// What observers are told, in order.
#[derive(Clone, Default)]
struct Told(Arc<Mutex<Vec<String>>>);

impl Told {
    fn push(&self, line: String) {
        self.0.lock().unwrap().push(line);
    }
    fn lines(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

impl Observer for Told {
    fn action_start(&mut self, exec: &Execution<'_>, _: &dyn MessageView) {
        self.push(format!("{} {} starts", exec.meta.id.0, exec.kind));
    }
    fn inline_action(&mut self, call: &InlineCall<'_>, _: &dyn MessageView) {
        self.push(format!("{} {} inline", call.within.0, call.kind));
    }
    fn facts(&mut self, info: &FactsInfo<'_>) {
        self.push(format!("{} {} {:?}", info.at.0, info.path, info.facts));
    }
    fn fault(&mut self, info: &FaultInfo<'_>) {
        let at = info.at.map(|at| at.0);
        self.push(format!("fault {at:?} {:?} {}", info.phase, info.message));
    }
}

fn told(f: &mut Fixture) -> Told {
    let told = Told::default();
    f.store.add_observer(told.clone());
    told
}

#[test]
fn observers_are_told_the_facts_after_the_action_and_before_the_reducer() {
    let mut f = fixture();
    let told = told(&mut f);
    f.worker(WorkerAction::Take(1)).unwrap();
    f.app(AppAction::RaiseAndCall(2));
    assert_eq!(
        told.lines(),
        [
            "1 worker.take starts",
            "1 /worker Limits { limit: 0, asked: 1 }",
            "2 app.raise_and_call starts",
            "2 worker.take inline",
            "2 /worker Limits { limit: 1, asked: 2 }",
        ]
    );
}

fn bugs(f: &Fixture) -> Vec<BugReport> {
    f.store.observer::<BugLog>().unwrap().reports().to_vec()
}

#[test]
fn a_bug_report_in_a_facts_function_is_placed_at_the_parent() {
    let mut f = fixture();
    f.store.add_observer(BugLog::new());
    f.worker(WorkerAction::BadFacts).unwrap();
    f.app(AppAction::CallBad); // the same inline
    let bugs = bugs(&f);
    let places: Vec<_> = bugs.iter().map(|bug| bug.place.as_ref().unwrap()).collect();
    assert_eq!(places.len(), 2);
    for (place, at) in places.iter().zip([1, 2]) {
        assert_eq!((place.phase, &*place.path), (Phase::Facts, "/"));
        assert_eq!(place.at, Some(ExecutionId(at)));
    }
}

#[test]
fn a_panic_in_a_facts_function_faults_an_execution_observers_saw_start() {
    let mut f = fixture();
    let told = told(&mut f);
    let outcome = f.worker(WorkerAction::PanickingFacts);
    assert_eq!(outcome, Err(DispatchError::Faulted("no facts".into())));
    assert_eq!(
        told.lines(),
        [
            "1 worker.panicking_facts starts",
            "fault Some(1) Facts no facts"
        ]
    );
    assert!(f.seen().is_empty(), "the reducer never ran");
}

#[test]
fn a_panic_in_an_inline_child_s_facts_is_its_caller_s() {
    let mut f = fixture();
    f.app(AppAction::CatchPanicking);
    assert!(f.store.state().caught, "like any panic of an inline call");
    assert!(f.seen().is_empty());

    let told = told(&mut f);
    let app = f.app;
    let outcome = f.store.dispatch_to(&app, AppAction::CallPanicking);
    assert_eq!(outcome, Err(DispatchError::Faulted("no facts".into())));
    assert_eq!(
        told.lines().last().unwrap(),
        "fault Some(2) Reducer no facts"
    );
}

#[test]
fn facts_are_taken_once() {
    let mut f = fixture();
    let Err(DispatchError::Faulted(message)) = f.worker(WorkerAction::TakeTwice) else {
        panic!("taken twice");
    };
    assert!(
        message.starts_with("no facts to take: taken already"),
        "{message}"
    );
}

/// An Action whose `kind()` reports a bug.
#[derive(Debug)]
struct Odd;

impl Message for Odd {
    const TYPE: &'static str = "odd.action";
    fn kind(&self) -> &'static str {
        bug_condition!("odd kind");
        Self::TYPE
    }
}
impl Action for Odd {}

struct OddWorker;

impl Reads for OddWorker {
    type Facts = ();
}

impl Component for OddWorker {
    type State = ();
    type Action = Odd;
    type Output = Never;
    no_effects!();
    fn reduce(mut ctx: ComponentContext<'_, Self>, Odd: Odd, _: &ActionMeta) {
        ctx.take_facts();
    }
    fn register(r: &mut ComponentRegistry<'_, Self>) {
        r.facts();
    }
}

#[derive(Default)]
struct OddState {
    odd: (),
}

struct OddApp;
const ODD: Child<OddApp, OddWorker> = Child::new("odd");

impl Component for OddApp {
    type State = OddState;
    type Action = Odd;
    type Output = Never;
    no_effects!();
    fn reduce(_: ComponentContext<'_, Self>, _: Odd, _: &ActionMeta) {}
    fn register(r: &mut ComponentRegistry<'_, Self>) {
        r.child(ODD, lens!(OddState => odd))
            .facts(|_, _, _| ())
            .bind();
    }
}

#[test]
fn a_bug_a_kind_reports_is_not_blamed_on_the_facts() {
    let (mut store, _sink) =
        Store::start::<OddApp>(OddState::default(), (), StoreOptions::default()).unwrap();
    store.add_observer(BugLog::new());
    let odd = store.mount(&root::<OddApp>().child(ODD)).unwrap();
    store.dispatch_to(&odd, Odd).unwrap();
    let reports = store.observer::<BugLog>().unwrap().reports();
    assert!(!reports.is_empty());
    for report in reports {
        let place = report.place.as_ref().unwrap();
        assert_ne!(place.phase, Phase::Facts);
        assert_eq!(&*place.path, "/odd");
    }
}

// ---------------------------------------------------------------------------
// Registration

struct Forgetful;
const FORGOTTEN: Child<Forgetful, Worker> = Child::new("worker");

impl Component for Forgetful {
    type State = AppState;
    type Action = AppAction;
    type Output = Never;
    no_effects!();
    fn reduce(_: ComponentContext<'_, Self>, _: AppAction, _: &ActionMeta) {}
    fn register(r: &mut ComponentRegistry<'_, Self>) {
        r.child(FORGOTTEN, lens!(AppState => worker))
            .service(Lens::identity())
            .on_output(|_, Raise, port| port.emit_action(AppAction::Raise))
            .bind();
    }
}

#[test]
fn freeze_reports_a_slot_that_binds_no_facts() {
    let mut registry = Registry::<AppState, ()>::new();
    registry.root::<Forgetful>();
    let Err(error) = registry.freeze() else {
        panic!("frozen without the worker's facts");
    };
    let path = "/worker".to_owned();
    assert_eq!(error.0, [Problem::NoFacts { path }]);
    assert_eq!(
        error.to_string(),
        "/worker reads facts but no slot binds them"
    );
}

/// Reads facts and does not say so.
struct Silent;

impl Reads for Silent {
    type Facts = u32;
}

impl Component for Silent {
    type State = u32;
    type Action = AppAction;
    type Output = Never;
    no_effects!();
    fn reduce(mut ctx: ComponentContext<'_, Self>, _: AppAction, _: &ActionMeta) {
        *ctx.state_mut() = ctx.take_facts();
    }
}

/// Mounts `Silent`, binding its facts if `BIND`.
struct Host<const BIND: bool>;

impl<const BIND: bool> Host<BIND> {
    const SILENT: Child<Self, Silent> = Child::new("silent");
}

impl<const BIND: bool> Component for Host<BIND> {
    type State = AppState;
    type Action = AppAction;
    type Output = Never;
    no_effects!();
    fn reduce(_: ComponentContext<'_, Self>, _: AppAction, _: &ActionMeta) {}
    fn register(r: &mut ComponentRegistry<'_, Self>) {
        let slot = r.child(Self::SILENT, lens!(AppState => limit));
        if BIND {
            slot.facts(|_, _, _| 1).bind();
        } else {
            slot.bind();
        }
    }
}

#[test]
fn freeze_reports_facts_bound_for_a_component_that_does_not_declare_them() {
    let mut registry = Registry::<AppState, ()>::new();
    registry.root::<Host<true>>();
    let Err(error) = registry.freeze() else {
        panic!("frozen with an undeclared reader");
    };
    let path = "/silent".to_owned();
    assert_eq!(error.0, [Problem::UndeclaredFacts { path }]);
    assert_eq!(
        error.to_string(),
        "/silent is given facts but does not declare that it reads them (`r.facts()`)"
    );
}

#[test]
fn facts_neither_declared_nor_bound_fault_at_the_first_read() {
    let options = StoreOptions::default();
    let (mut store, _sink) = Store::start::<Host<false>>(AppState::default(), (), options).unwrap();
    let path = root::<Host<false>>().child(Host::<false>::SILENT);
    let silent = store.mount(&path).unwrap();
    let Err(DispatchError::Faulted(message)) = store.dispatch_to(&silent, AppAction::Raise) else {
        panic!("read facts from nowhere");
    };
    assert!(message.contains("never supplied"), "{message}");
}

/// A root that reads facts, which nothing can supply.
struct Rootless;

impl Reads for Rootless {
    type Facts = ();
}

impl Component for Rootless {
    type State = ();
    type Action = AppAction;
    type Output = Never;
    no_effects!();
    fn reduce(_: ComponentContext<'_, Self>, _: AppAction, _: &ActionMeta) {}
    fn register(r: &mut ComponentRegistry<'_, Self>) {
        r.facts();
    }
}

#[test]
fn freeze_reports_a_root_that_reads_facts() {
    let mut registry = Registry::<(), ()>::new();
    registry.root::<Rootless>();
    let Err(error) = registry.freeze() else {
        panic!("frozen with a root that reads facts");
    };
    assert_eq!(error.0, [Problem::NoFacts { path: "/".into() }]);
}

// ---------------------------------------------------------------------------
// The harness

#[test]
fn a_harness_supplies_each_reducer_s_facts() {
    let mut harness = Harness::<Worker>::new();
    let mut state = WorkerState::default();
    let facts = |limit| Limits { limit, asked: 0 };
    harness
        .facts(facts(8))
        .reduce(&mut state, WorkerAction::Take(1));
    // A refusal runs no reducer: the facts wait for the next.
    harness.facts(facts(9));
    let refused = harness.dispatch(&mut state, WorkerAction::Refused);
    assert!(refused.is_err());
    harness.dispatch(&mut state, WorkerAction::Take(1)).unwrap();
    assert_eq!(state.seen, [facts(8), facts(9)]);
}

#[test]
#[should_panic(expected = "never supplied")]
fn a_harness_does_not_reuse_facts() {
    let mut harness = Harness::<Worker>::new();
    let mut state = WorkerState::default();
    harness.facts(Limits { limit: 8, asked: 0 });
    harness.reduce(&mut state, WorkerAction::Take(1));
    harness.reduce(&mut state, WorkerAction::Take(1));
}
