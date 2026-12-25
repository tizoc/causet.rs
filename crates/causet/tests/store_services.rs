//! A host changes its Services between root inputs, with `services_mut`.

use causet::hosting::EventBus;
use causet::*;

#[derive(Debug, Action)]
#[causet(type = "app.action")]
enum AppAction {
    Add(u32),
    Send,
    Boom,
}

#[derive(Debug, Effect)]
#[causet(type = "app.effect")]
struct Send;

#[derive(Debug, Event)]
#[causet(type = "app.arrived")]
struct Arrived(u32);

impl Adapts<Arrived> for App {
    fn adapt(Arrived(n): Arrived, port: &mut ActionPort<'_, Self>) {
        port.emit_action(AppAction::Add(n));
    }
}

#[derive(Default)]
struct Outbox {
    ready: bool,
    sent: u32,
    /// Sends an Event, as a worker would, when the host asks it to.
    reply_to: Option<(EventSink, Mount<App>)>,
    /// A receiver the host takes out once.
    requests: Option<Vec<u32>>,
}

struct App;

impl Component for App {
    type State = u32;
    type Service = Outbox;
    type Action = AppAction;
    type Effect = Send;
    type Output = Never;

    fn reduce(mut ctx: ComponentContext<'_, Self>, action: AppAction, _: &ActionMeta) {
        match action {
            AppAction::Add(n) => *ctx.state_mut() += n,
            AppAction::Send => ctx.into_emitter().emit_effect(Send),
            AppAction::Boom => panic!("boom"),
        }
    }

    fn handle(mut ctx: EffectContext<'_, Self>, Send: Send, _: &EffectMeta) {
        let outbox = ctx.service();
        if outbox.ready {
            outbox.sent += 1;
        }
    }

    fn register(r: &mut ComponentRegistry<'_, Self>) {
        r.event::<Arrived>();
    }
}

impl Outbox {
    fn arrive(&mut self, n: u32) -> Result<(), SendError<Arrived>> {
        let (sink, app) = self.reply_to.as_ref().unwrap();
        sink.try_send_to(app, Arrived(n))
    }
}

fn store() -> (Store<u32, Outbox>, Mount<App>) {
    let outbox = Outbox {
        requests: Some(vec![1, 2]),
        ..Outbox::default()
    };
    let (store, _) = Store::start::<App>(0, outbox, StoreOptions::default()).unwrap();
    let app = store.mount(&root::<App>()).unwrap();
    (store, app)
}

#[test]
fn a_host_changes_its_services_between_root_inputs() {
    let (mut store, app) = store();
    let requests = store.services_mut().requests.take().unwrap();
    for n in requests {
        store.dispatch_to(&app, AppAction::Add(n)).unwrap();
    }
    assert_eq!(*store.state(), 3);

    store.dispatch_to(&app, AppAction::Send).unwrap();
    assert_eq!(store.services().sent, 0);
    store.services_mut().ready = true;
    store.dispatch_to(&app, AppAction::Send).unwrap();
    assert_eq!(store.services().sent, 1, "the handler sees the change");
}

#[test]
fn a_faulted_store_s_services_can_still_be_shut_down() {
    let (mut store, app) = store();
    assert!(store.dispatch_to(&app, AppAction::Boom).is_err());
    store.services_mut().ready = false;
    assert_eq!(store.services_mut().requests.take(), Some(vec![1, 2]));
}

#[test]
fn the_services_can_be_replaced_whole() {
    let (mut store, app) = store();
    let old = std::mem::take(store.services_mut());
    assert_eq!(old.requests, Some(vec![1, 2]));
    store.services_mut().ready = true;
    store.dispatch_to(&app, AppAction::Send).unwrap();
    assert_eq!(store.services().sent, 1);
}

/// The Store lane is the thread's that last ran a root input: from any
/// other, an Event sent through `services_mut` takes the bounded worker lane.
#[test]
fn an_event_sent_from_here_takes_its_thread_s_lane() {
    let mut registry = Registry::<u32, Outbox>::new();
    registry.root::<App>();
    let protocol = registry.freeze().unwrap();
    let (sink, inbox) = EventBus::new(&protocol, 1);
    let options = StoreOptions::default();
    let mut store = Store::new(protocol, 0, Outbox::default(), inbox, options).unwrap();
    let app = store.mount(&root::<App>()).unwrap();
    store.services_mut().reply_to = Some((sink, app));

    // Nothing has run here yet: the worker lane, with room for one.
    store.services_mut().arrive(1).unwrap();
    assert!(store.services_mut().arrive(2).is_err());
    store.drain_events(8).unwrap();

    // This thread has the Store lane now.
    for n in [10, 20, 30] {
        store.services_mut().arrive(n).unwrap();
    }
    store.drain_events(8).unwrap();
    assert_eq!(*store.state(), 61);

    // On another thread, the same until it runs something there.
    let store = std::thread::spawn(move || {
        store.services_mut().arrive(100).unwrap();
        assert!(store.services_mut().arrive(200).is_err());
        store.drain_events(8).unwrap();
        for n in [1_000, 2_000] {
            store.services_mut().arrive(n).unwrap();
        }
        store.drain_events(8).unwrap();
        store
    })
    .join()
    .unwrap();
    assert_eq!(*store.state(), 3_161);
}
