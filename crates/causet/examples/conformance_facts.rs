//! A trace of facts and of Actions a port sends straight to a child, printed
//! one step per line, for a port in another language to compare against. The
//! observers' lines are interleaved with the slots' and the reducers' own, so
//! the trace says when the facts were computed, not only what they were.
//!
//! `cargo run -p causet --example conformance_facts > facts.txt`

use std::sync::Arc;

use causet::hosting::EventBus;
use causet::observers::{
    Execution, FactsInfo, InlineCall, MessageView, Observer, Refusal, RefusedBy, SentFrom,
};
use causet::*;

/// Moves on by one at each reading, so the trace tells every reading apart.
struct Ticks(Timestamp);

impl Clock for Ticks {
    fn now(&mut self) -> Timestamp {
        self.0 += 1;
        self.0
    }
}

/// What every component here is told: a number its parent keeps, what the
/// Action asked, and the time the slot was given.
#[derive(Debug)]
struct Told {
    parent: u32,
    asked: u32,
    at: Timestamp,
}

/// What a slot computes, and says it did.
fn told(slot: &str, parent: u32, asked: u32, at: Timestamp) -> Told {
    println!("compute {slot} asked {asked}");
    Told { parent, asked, at }
}

/// What a reducer read.
fn reduced(component: &str, asked: u32, facts: Told, meta: &ActionMeta) {
    assert_eq!((facts.asked, facts.at), (asked, meta.time));
    println!("reduce {component} asked {asked} told {}", facts.parent);
}

// Keeps numbers. The worker's child, and the worker's siblings.
struct Keeper;

#[derive(Debug, Action)]
#[causet(type = "keeper.action", kind = "keeper.keep")]
struct Keep(u32);

#[derive(Debug, Output)]
#[causet(type = "keeper.output", kind = "keeper.kept")]
struct Kept(u32);

impl Reads for Keeper {
    type Facts = Told;
}

impl Component for Keeper {
    type State = Vec<u32>;
    type Action = Keep;
    type Output = Kept;
    no_effects!();

    fn reduce(mut ctx: ComponentContext<'_, Self>, Keep(n): Keep, meta: &ActionMeta) {
        reduced("keeper", n, ctx.take_facts(), meta);
        ctx.state_mut().push(n);
        ctx.into_emitter().emit_output(Kept(n));
    }

    fn register(r: &mut ComponentRegistry<'_, Self>) {
        r.facts();
    }
}

// Emits on every route, and holds a keeper of its own.
struct Worker;

#[derive(Debug, Default)]
struct WorkerState {
    taken: Vec<u32>,
    part: Vec<u32>,
}

#[derive(Debug, Action)]
#[causet(type = "worker.action")]
enum WorkerAction {
    /// Refused for 13.
    Take(u32),
    /// Queues a `Take` before and after its Output, then an Effect.
    Spread(u32),
    /// Takes, then calls its part inline.
    CallPart(u32),
}

#[derive(Debug, Effect)]
#[causet(type = "worker.effect", kind = "worker.ask")]
struct Ask(u32);

#[derive(Debug, Event)]
#[causet(type = "worker.event", kind = "worker.answered")]
struct Answered(u32);

#[derive(Debug, Output)]
#[causet(type = "worker.output", kind = "worker.done")]
struct Done(u32);

const PART: Child<Worker, Keeper> = Child::new("part");

impl WorkerAction {
    fn asked(&self) -> u32 {
        match self {
            WorkerAction::Take(n) | WorkerAction::Spread(n) | WorkerAction::CallPart(n) => *n,
        }
    }
}

impl Reads for Worker {
    type Facts = Told;
}

impl Component for Worker {
    type State = WorkerState;
    type Service = ();
    type Action = WorkerAction;
    type Effect = Ask;
    type Output = Done;

    fn is_enabled(_: &WorkerState, action: &WorkerAction, _: Timestamp) -> bool {
        !matches!(action, WorkerAction::Take(13))
    }

    fn reduce(mut ctx: ComponentContext<'_, Self>, action: WorkerAction, meta: &ActionMeta) {
        reduced("worker", action.asked(), ctx.take_facts(), meta);
        match action {
            WorkerAction::Take(n) => ctx.state_mut().taken.push(n),
            WorkerAction::Spread(n) => {
                let mut out = ctx.into_emitter();
                out.emit_action(WorkerAction::Take(n + 1));
                out.emit_output(Done(n));
                out.emit_action(WorkerAction::Take(n + 2));
                out.emit_effect(Ask(n + 3));
            }
            WorkerAction::CallPart(n) => {
                ctx.state_mut().taken.push(n);
                ctx.reduce_child(PART, Keep(n + 1));
            }
        }
    }

    fn handle(mut ctx: EffectContext<'_, Self>, Ask(n): Ask, _: &EffectMeta) {
        ctx.dispatch(WorkerAction::Take(n));
        ctx.reply::<Answered>().try_send(Answered(n + 1)).unwrap();
    }

    fn register(r: &mut ComponentRegistry<'_, Self>) {
        r.facts();
        r.child(PART, lens!(WorkerState => part))
            .facts(|worker, Keep(n), now| told("part", worker.taken.len() as u32, *n, now))
            .on_output(|_, Kept(n), port| port.emit_action(WorkerAction::Take(n)))
            .bind();
        r.event::<Answered>();
    }
}

impl Adapts<Answered> for Worker {
    fn adapt(Answered(n): Answered, port: &mut ActionPort<'_, Self>) {
        port.to_child(PART, Keep(n));
        port.emit_action(WorkerAction::Take(n + 1));
        port.to_child(PART, Keep(n + 2));
    }
}

struct App;

#[derive(Debug, Default)]
struct AppState {
    limit: u32,
    worker: WorkerState,
    history: Vec<u32>,
    /// Never created.
    spare: Option<Vec<u32>>,
}

#[derive(Debug, Action)]
#[causet(type = "app.action")]
enum AppAction {
    Raise,
    /// Queues for its children, with the limit raised in between.
    Send(u32),
    /// Calls the worker inline, the limit raised before each call.
    Call(u32),
}

const WORKER: Child<App, Worker> = Child::new("worker");
const HISTORY: Child<App, Keeper> = Child::new("history");
const SPARE: Child<App, Keeper> = Child::new("spare");

impl Component for App {
    type State = AppState;
    type Action = AppAction;
    type Output = Never;
    no_effects!();

    fn reduce(mut ctx: ComponentContext<'_, Self>, action: AppAction, _: &ActionMeta) {
        match action {
            AppAction::Raise => ctx.state_mut().limit += 1,
            AppAction::Send(n) => {
                let mut out = ctx.into_emitter();
                out.to_child(WORKER, WorkerAction::Take(n));
                out.emit_action(AppAction::Raise);
                out.to_child(WORKER, WorkerAction::Take(n + 1));
                out.to_child(WORKER, WorkerAction::Take(13));
                out.to_child(HISTORY, Keep(14));
                out.to_child(HISTORY, Keep(15));
                out.to_child(SPARE, Keep(n + 2));
            }
            AppAction::Call(n) => {
                ctx.state_mut().limit += 1;
                ctx.reduce_child(WORKER, WorkerAction::Spread(n));
                ctx.state_mut().limit += 1;
                ctx.reduce_child(WORKER, WorkerAction::CallPart(n + 10));
                ctx.reduce_child(WORKER, WorkerAction::Take(13));
            }
        }
    }

    fn register(r: &mut ComponentRegistry<'_, Self>) {
        r.child(WORKER, lens!(AppState => worker))
            .service(Lens::identity())
            .facts(|app, action, now| told("worker", app.limit, action.asked(), now))
            // To the worker's sibling, before and after the limit is raised.
            .on_output(|_, Done(n), port| {
                port.to_child(HISTORY, Keep(n));
                port.emit_action(AppAction::Raise);
                port.to_child(HISTORY, Keep(n + 1));
                port.to_child(HISTORY, Keep(14));
            })
            .bind();
        r.child(HISTORY, lens!(AppState => history))
            .admit(|_, Keep(n), _| *n != 14)
            .facts(|app, Keep(n), now| told("history", app.limit, *n, now))
            .on_output(|_, Kept(_), _| {})
            .bind();
        r.child(SPARE, lens!(AppState => spare?))
            .facts(|app, Keep(n), now| told("spare", app.limit, *n, now))
            .on_output(|_, Kept(_), _| {})
            .bind();
    }
}

fn origin(o: &Option<Origin>) -> String {
    match o {
        None => "-".into(),
        Some(o) => format!(
            "{}/{:016x}/{}/{}",
            o.causal.0, o.component.0, o.emission_ordinal, o.lowering_ordinal
        ),
    }
}

fn sent(s: &SentFrom) -> String {
    match s {
        SentFrom::Root => "root".into(),
        SentFrom::Effect(at) => format!("effect {}", at.0),
        SentFrom::Queued(o) => format!("queued {}", origin(&Some(*o))),
        SentFrom::Inline(at) => format!("inline {}", at.0),
    }
}

fn by(b: RefusedBy) -> &'static str {
    match b {
        RefusedBy::RootGuard => "root-guard",
        RefusedBy::Guard => "guard",
        RefusedBy::Component => "component",
        RefusedBy::Absent => "absent",
    }
}

/// Prints each boundary as it is reached.
struct Steps;

impl Steps {
    fn start(exec: &Execution<'_>) {
        println!(
            "exec {} time {} {:?} {} {} causal {} origin {} answers {} depth {}",
            exec.meta.id.0,
            exec.meta.time,
            exec.category,
            exec.path,
            exec.kind,
            exec.meta.causal_execution_id().0,
            origin(&exec.meta.origin),
            exec.answers.map_or("-".into(), |a| a.0.to_string()),
            exec.meta.depth
        );
    }
}

impl Observer for Steps {
    fn action_start(&mut self, exec: &Execution<'_>, _: &dyn MessageView) {
        Steps::start(exec);
    }
    fn action_finish(&mut self, exec: &Execution<'_>) {
        println!("finish {}", exec.meta.id.0);
    }
    fn action_settled(&mut self, exec: &Execution<'_>) {
        println!("settled {}", exec.meta.id.0);
    }
    fn effect_start(&mut self, exec: &Execution<'_>, _: &dyn MessageView) {
        Steps::start(exec);
    }
    fn effect_finish(&mut self, exec: &Execution<'_>) {
        println!("finish {}", exec.meta.id.0);
    }
    fn event_start(&mut self, exec: &Execution<'_>, _: &dyn MessageView) {
        Steps::start(exec);
    }
    fn event_finish(&mut self, exec: &Execution<'_>) {
        println!("finish {}", exec.meta.id.0);
    }
    fn event_settled(&mut self, exec: &Execution<'_>) {
        println!("settled {}", exec.meta.id.0);
    }
    fn action_refused(&mut self, r: &Refusal<'_>, _: &dyn MessageView) {
        println!(
            "refused {} {} {} by {} at {}",
            r.path,
            r.kind,
            sent(&r.sent),
            by(r.by),
            r.time
        );
    }
    fn inline_action(&mut self, i: &InlineCall<'_>, _: &dyn MessageView) {
        println!("inline {} {} within {}", i.path, i.kind, i.within.0);
    }
    fn facts(&mut self, info: &FactsInfo<'_>) {
        println!(
            "facts {} {:016x} for {} {:?}",
            info.path, info.instance.0, info.at.0, info.facts
        );
    }
}

fn main() {
    let mut registry = Registry::<AppState, ()>::new();
    registry.root::<App>();
    registry.admit(root::<App>().child(HISTORY), |_, _, Keep(n), _| *n != 15);
    let protocol = registry.freeze().unwrap();
    let (sink, inbox) = EventBus::new(&protocol, 16);
    let options = StoreOptions::with_clock(Ticks(1_000));
    let state = AppState::default();
    let mut store = Store::new(Arc::clone(&protocol), state, (), inbox, options).unwrap();
    store.add_observer(Steps);
    let app = protocol.resolve(&root::<App>()).unwrap();
    let worker = protocol.resolve(&root::<App>().child(WORKER)).unwrap();
    let history = protocol.resolve(&root::<App>().child(HISTORY)).unwrap();
    let spare = protocol.resolve(&root::<App>().child(SPARE)).unwrap();

    println!("scenario facts");
    // From outside, admitted and refused by each check: none are computed
    // for a refused Action.
    store.dispatch_to(&worker, WorkerAction::Take(1)).unwrap();
    store.dispatch_to(&worker, WorkerAction::Take(13)).unwrap();
    for n in [14, 15, 2] {
        store.dispatch_to(&history, Keep(n)).unwrap();
    }
    store.dispatch_to(&spare, Keep(3)).unwrap();
    // The worker's own queue, its Output straight to a sibling, and its
    // Effect's child; then its answer, straight to the worker's part.
    store
        .dispatch_to(&worker, WorkerAction::Spread(20))
        .unwrap();
    store.drain_events(16).unwrap();
    // Queued by the parent.
    store.dispatch_to(&app, AppAction::Send(30)).unwrap();
    // Inline, two levels deep, with Outputs lowered inside the calls.
    store.dispatch_to(&app, AppAction::Call(40)).unwrap();
    store.drain_events(16).unwrap();
    store
        .dispatch_to(&worker, WorkerAction::CallPart(60))
        .unwrap();
    // An Event no Effect asked for.
    sink.try_send_to(&worker, Answered(70)).unwrap();
    store.drain_events(16).unwrap();

    let s = store.state();
    println!(
        "state limit {} taken {:?} part {:?} history {:?}",
        s.limit, s.worker.taken, s.worker.part, s.history
    );
}
