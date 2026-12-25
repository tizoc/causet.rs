//! `ActionPort::to_child`: a lowerer or an Event adapter sends an Action
//! straight to a child of the port's component. It takes its place in the
//! queue, carries the Output's or Event's origin, and passes the child's
//! checks as any queued Action does.

use causet::observers::{RefusedBy, SentFrom, TraceEntry, TraceLog};
use causet::*;

#[derive(Debug, Action)]
#[causet(type = "kid.action")]
enum KidAction {
    /// Emits its Action, an Output, then another Action.
    Tell(u32),
    Note(u32),
}

#[derive(Debug, Output)]
#[causet(type = "kid.output")]
struct Told(u32);

struct Kid;

impl Component for Kid {
    type State = Vec<u32>;
    type Action = KidAction;
    type Output = Told;
    no_effects!();

    fn is_enabled(_: &Vec<u32>, action: &KidAction, _: Timestamp) -> bool {
        !matches!(action, KidAction::Note(13))
    }

    fn reduce(mut ctx: ComponentContext<'_, Self>, action: KidAction, _: &ActionMeta) {
        match action {
            KidAction::Tell(n) => {
                let mut out = ctx.into_emitter();
                out.emit_action(KidAction::Note(100));
                out.emit_output(Told(n));
                out.emit_action(KidAction::Note(200));
            }
            KidAction::Note(n) => ctx.state_mut().push(n),
        }
    }
}

#[derive(Debug, Action)]
#[causet(type = "app.action")]
struct Counted(u32);

#[derive(Debug, Event)]
#[causet(type = "app.heard")]
struct Heard(u32);

/// Never mounted.
struct Other;

impl Component for Other {
    type State = u32;
    type Action = Counted;
    type Output = Never;
    no_effects!();
    fn reduce(_: ComponentContext<'_, Self>, _: Counted, _: &ActionMeta) {}
}

#[derive(Debug, Default)]
struct AppState {
    closed: bool,
    counted: Vec<u32>,
    a: Vec<u32>,
    b: Vec<u32>,
    /// Absent until created.
    c: Option<Vec<u32>>,
}

/// Counted, it calls `a` inline.
const INLINE: u32 = 99;

struct App;
const A: Child<App, Kid> = Child::new("a");
const B: Child<App, Kid> = Child::new("b");
const C: Child<App, Kid> = Child::new("c");
/// `c`'s name, for a component `c` does not hold.
const MISTYPED: Child<App, Other> = Child::new("c");
/// Never bound.
const LOST: Child<App, Kid> = Child::new("lost");

impl Component for App {
    type State = AppState;
    type Action = Counted;
    type Output = Never;
    no_effects!();

    fn reduce(mut ctx: ComponentContext<'_, Self>, Counted(n): Counted, _: &ActionMeta) {
        ctx.state_mut().counted.push(n);
        if n == INLINE {
            // Its Output is lowered inside this call.
            ctx.reduce_child(A, KidAction::Tell(1));
        }
    }

    fn register(r: &mut ComponentRegistry<'_, Self>) {
        // What `a` tells goes to its sibling, before and after the parent.
        r.child(A, lens!(AppState => a))
            .on_output(|_, Told(n), port| {
                port.to_child(B, KidAction::Note(n));
                port.emit_action(Counted(n));
                port.to_child(B, KidAction::Note(n + 1));
            })
            .bind();
        r.child(B, lens!(AppState => b))
            .admit(|app, _, _| !app.closed)
            .on_output(|_, Told(_), _| {})
            .bind();
        r.child(C, lens!(AppState => c?))
            .on_output(|_, Told(_), _| {})
            .bind();
        r.event::<Heard>();
    }
}

impl Adapts<Heard> for App {
    fn adapt(Heard(n): Heard, port: &mut ActionPort<'_, Self>) {
        match n {
            0 => port.to_child(LOST, KidAction::Note(n)),
            1 => port.to_child(MISTYPED, Counted(n)),
            2 => port.to_child(C, KidAction::Note(n)),
            _ => port.to_child(B, KidAction::Note(n)),
        }
    }
}

struct Fixture {
    store: Store<AppState, ()>,
    sink: EventSink,
}

fn fixture(state: AppState) -> Fixture {
    let options = StoreOptions::with_clock(ManualClock::new(1_000));
    let (mut store, sink) = Store::start::<App>(state, (), options).unwrap();
    store.add_observer(TraceLog::new());
    Fixture { store, sink }
}

impl Fixture {
    fn tell(&mut self, n: u32) {
        let a = self.store.mount(&root::<App>().child(A)).unwrap();
        self.store.dispatch_to(&a, KidAction::Tell(n)).unwrap();
    }

    fn hear(&mut self, n: u32) -> Result<usize, DispatchError> {
        let app = self.store.mount(&root::<App>()).unwrap();
        self.sink.try_send_to(&app, Heard(n)).unwrap();
        self.store.drain_events(8)
    }

    fn trace(&self) -> Vec<TraceEntry> {
        let log = self.store.observer::<TraceLog>().unwrap();
        log.entries().to_vec()
    }
}

#[test]
fn a_lowered_action_reaches_a_sibling_in_queue_order() {
    let mut f = fixture(AppState::default());
    f.tell(7);
    let state = f.store.state();
    assert_eq!((&state.a[..], &state.b[..]), (&[100, 200][..], &[7, 8][..]));
    let order: Vec<_> = f
        .trace()
        .iter()
        .map(|e| format!("{} {}", e.path, e.kind))
        .collect();
    assert_eq!(
        order,
        [
            "/a kid.tell",
            "/a kid.note",
            "/b kid.note",
            "/ app.action",
            "/b kid.note",
            "/a kid.note"
        ]
    );
}

#[test]
fn everything_one_output_lowers_to_shares_its_origin() {
    let mut f = fixture(AppState::default());
    f.tell(7);
    let trace = f.trace();
    let from = f.store.protocol();
    let a = from.instance_of(&from.resolve(&root::<App>().child(A)).unwrap());
    let origins: Vec<_> = trace[2..5].iter().map(|e| e.origin.unwrap()).collect();
    for (i, origin) in origins.iter().enumerate() {
        assert_eq!(origin.causal, trace[0].id);
        assert_eq!(origin.component, a, "the child that reported the Output");
        assert_eq!(origin.emission_ordinal, 1);
        assert_eq!(origin.lowering_ordinal, i as u32);
    }
}

#[test]
fn an_adapter_reaches_a_child() {
    let mut f = fixture(AppState::default());
    f.hear(5).unwrap();
    assert_eq!(f.store.state().b, [5]);
    assert!(f.store.state().counted.is_empty(), "nothing forwarded it");
    let trace = f.trace();
    assert_eq!((&*trace[1].path, trace[1].causal), ("/b", trace[0].id));
}

#[test]
fn the_child_s_checks_still_run() {
    let refusals = |f: &Fixture| {
        let log = f.store.observer::<TraceLog>().unwrap();
        log.refusals()
            .iter()
            .map(|r| {
                (
                    r.path.to_string(),
                    r.by,
                    matches!(r.sent, SentFrom::Queued(_)),
                )
            })
            .collect::<Vec<_>>()
    };
    let mut f = fixture(AppState::default());
    f.hear(13).unwrap();
    assert_eq!(refusals(&f), [("/b".into(), RefusedBy::Component, true)]);

    let mut f = fixture(AppState {
        closed: true,
        ..AppState::default()
    });
    f.hear(5).unwrap();
    assert_eq!(refusals(&f), [("/b".into(), RefusedBy::Guard, true)]);
    assert!(f.store.state().b.is_empty());
}

#[test]
fn an_absent_child_refuses() {
    let mut f = fixture(AppState::default());
    f.hear(2).unwrap();
    let log = f.store.observer::<TraceLog>().unwrap();
    let refusal = &log.refusals()[0];
    assert_eq!((&*refusal.path, refusal.by), ("/c", RefusedBy::Absent));

    let mut f = fixture(AppState {
        c: Some(vec![]),
        ..AppState::default()
    });
    f.hear(2).unwrap();
    assert_eq!(f.store.state().c, Some(vec![2]));
}

#[test]
fn an_inline_child_s_output_is_lowered_to_a_sibling() {
    let mut f = fixture(AppState::default());
    let app = f.store.mount(&root::<App>()).unwrap();
    f.store.dispatch_to(&app, Counted(INLINE)).unwrap();
    let state = f.store.state();
    assert_eq!((&state.a[..], &state.b[..]), (&[100, 200][..], &[1, 2][..]));
    let trace = f.trace();
    let to_b: Vec<_> = trace.iter().filter(|e| &*e.path == "/b").collect();
    for (entry, lowering) in to_b.iter().zip([0, 2]) {
        let origin = entry.origin.unwrap();
        assert_eq!(origin.causal, trace[0].id, "the caller's execution");
        assert_eq!(origin.lowering_ordinal, lowering);
    }
}

#[test]
fn a_slot_of_another_type_faults_the_store() {
    let mut f = fixture(AppState::default());
    assert!(matches!(f.hear(1), Err(DispatchError::Faulted(_))));
}

#[test]
fn an_unbound_slot_faults_the_store_as_a_reducer_s_does() {
    let mut f = fixture(AppState::default());
    let Err(DispatchError::Faulted(message)) = f.hear(0) else {
        panic!("an unbound slot was reached");
    };
    assert_eq!(message, "slot lost is not bound under /");
}
