//! The wallet-send component.
//!
//! Its decisions depend on the rest of the node: whether the RPC is still
//! pending, whether the chain and mempool still match an attempt's pins,
//! which commitments the mempool already spends. A component sees its own
//! State only, so it is told that as facts (`SendFacts`), which the parent
//! computes as each reducer runs (`crate::node::send_facts`). It owns its
//! whole lifecycle otherwise: the pages and proofs it asks for, their
//! deadlines, its retries. What it asks of the rest of the node leaves as an
//! Output, which the parent lowers.

use std::collections::BTreeSet;
use std::time::Duration;

use causet::*;
use serde::{Deserialize, Serialize};

use crate::domain::{Commitment, Root, RpcId, SendRequest, SendResponse, SubmittedTx};
use crate::mempool::{OwnedOutputsChunk, OwnedOutputsCursor, OwnedOutputsReadError};
use crate::node::NodeServices;
use crate::state::{
    Answer, CollectRequest, MempoolRequest, MempoolTransition, OwnedUtxosChunk,
    PersistedTransition, ProveRequest, WalletSendState,
};

/// What `Start` found when it read the node.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StartPlan {
    Noop,
    Reject {
        req: SendRequest,
        error: String,
    },
    Collect {
        anchor_root: Root,
        timestamp_ms: u64,
        req: SendRequest,
        mempool_cursor: OwnedOutputsCursor,
    },
}

/// Whether a collection may go on, given the node's RPC, chain and mempool.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CollectionGuard {
    /// Everything still matches.
    Continue,
    /// A pin went stale: start the attempt again.
    Retry,
    /// The RPC is gone or changed: drop the attempt.
    Noop,
}

/// The answer to a send that waited too long.
pub(crate) const TIMED_OUT: &str = "timed out waiting for an answer";

/// What a transition is told of the rest of the node, by Action: computed by
/// the parent, which can read it, just before the reducer runs. A plan or a
/// guard here also reads wallet send's own State, as it was before the
/// reducer: the reducer acts on it before it changes what it was read from.
#[derive(Debug)]
pub enum SendFacts {
    /// The Action depends on wallet send's own State only.
    None,
    Start(StartPlan),
    Page {
        guard: CollectionGuard,
        /// The page's commitments the mempool already spends.
        spent: BTreeSet<Commitment>,
    },
    MempoolPage {
        guard: CollectionGuard,
        /// The page, read when the guard says to continue.
        chunk: Option<Result<OwnedOutputsChunk, OwnedOutputsReadError>>,
    },
    Proved {
        rpc_pending: bool,
    },
}

/// How long a send waits for any one answer (a page, a proof, a hydration)
/// before it gives up.
pub const ANSWER_TIMEOUT: Duration = Duration::from_secs(30);

// ---------------------------------------------------------------------------
// Its I/O: the UTXO database and the prover, each answering through the Event
// it is given a Reply for.

#[derive(Debug, Event)]
#[causet(type = "wallet_send.collected")]
pub struct Collected {
    pub request: CollectRequest,
    pub result: Result<OwnedUtxosChunk, String>,
}

#[derive(Debug, Event)]
#[causet(type = "wallet_send.proved")]
pub struct Proved {
    pub request_id: RequestId,
    pub rpc_id: RpcId,
    pub result: Result<SubmittedTx, String>,
}

pub trait UtxoDb: Send {
    fn collect(&mut self, request: CollectRequest, reply: Reply<Collected>);
}

pub trait Prover: Send {
    fn prove(&mut self, request: ProveRequest, reply: Reply<Proved>);
}

#[derive(Debug, Effect)]
#[causet(type = "wallet_send.effect")]
pub enum WalletSendEffect {
    /// Read one persisted page.
    Collect(CollectRequest),
    /// Build, sign and prove the transaction.
    Prove(ProveRequest),
    Arm {
        deadline: RequestId,
    },
}

#[derive(Debug, Action)]
#[causet(type = "wallet_send.action")]
pub enum WalletSendAction {
    Cancel {
        rpc_id: RpcId,
    },
    Start {
        rpc_id: RpcId,
    },
    /// The heartbeat: at most one mempool page continues, round robin.
    ContinueScans,
    ScanMempool {
        request: MempoolRequest,
    },
    PersistedPage {
        request: CollectRequest,
        result: Result<OwnedUtxosChunk, String>,
    },
    Proved {
        request_id: RequestId,
        rpc_id: RpcId,
        result: Result<SubmittedTx, String>,
    },
    /// A deadline fired: if its send still waits on that answer, the send
    /// gives up.
    Expired {
        deadline: RequestId,
    },
    Rejected {
        rpc_id: RpcId,
        error: String,
    },
}

/// What wallet send asks of the rest of the node, in order.
#[derive(Debug, Output)]
#[causet(type = "wallet_send.output")]
pub enum WalletSendOutput {
    HydrationQuery {
        rpc_id: RpcId,
        anchor_root: Root,
        selection_error: String,
    },
    HydrationForget {
        rpc_id: RpcId,
    },
    Submit(SubmittedTx),
    Respond {
        rpc_id: RpcId,
        response: SendResponse,
    },
}

pub struct WalletSend;

impl Reads for WalletSend {
    type Facts = SendFacts;
}

impl Component for WalletSend {
    type State = WalletSendState;
    type Service = NodeServices;
    type Action = WalletSendAction;
    type Effect = WalletSendEffect;
    type Output = WalletSendOutput;

    /// The checks on wallet send's own State; those that read the rest of
    /// the node are the parent's, on the slot.
    fn is_enabled(state: &WalletSendState, action: &WalletSendAction, _: Timestamp) -> bool {
        match action {
            WalletSendAction::Cancel { rpc_id } => state.has_work(*rpc_id),
            WalletSendAction::Start { rpc_id } | WalletSendAction::Rejected { rpc_id, .. } => {
                state.can_start(*rpc_id)
            }
            WalletSendAction::PersistedPage { request, .. } => {
                state.is_collecting_persisted(request)
            }
            WalletSendAction::ScanMempool { request } => state.is_collecting_mempool(request),
            WalletSendAction::Proved {
                request_id, rpc_id, ..
            } => state.is_proving(*rpc_id, *request_id),
            WalletSendAction::ContinueScans | WalletSendAction::Expired { .. } => true,
        }
    }

    fn reduce(mut ctx: ComponentContext<'_, Self>, action: WalletSendAction, _: &ActionMeta) {
        let facts = ctx.take_facts();
        match action {
            WalletSendAction::Cancel { rpc_id } => {
                if ctx.state_mut().cancel(rpc_id) {
                    ctx.into_emitter()
                        .emit_output(WalletSendOutput::HydrationForget { rpc_id });
                }
            }
            WalletSendAction::Start { rpc_id } => {
                let SendFacts::Start(plan) = facts else {
                    return mistold("Start");
                };
                start(ctx, rpc_id, plan)
            }
            WalletSendAction::ContinueScans => match ctx.state().next_mempool_scan_request() {
                Ok(Some(request)) => ctx
                    .into_emitter()
                    .emit_action(WalletSendAction::ScanMempool { request }),
                Ok(None) => {}
                Err(rpc_id) => {
                    bug_condition!(rpc_id = rpc_id; "wallet-send mempool scan readiness is inconsistent");
                }
            },
            WalletSendAction::PersistedPage { request, result } => {
                let SendFacts::Page { guard, spent } = facts else {
                    return mistold("PersistedPage");
                };
                persisted_page(ctx, request, result, guard, &spent)
            }
            WalletSendAction::ScanMempool { request } => {
                let SendFacts::MempoolPage { guard, chunk } = facts else {
                    return mistold("ScanMempool");
                };
                mempool_page(ctx, request, guard, chunk)
            }
            WalletSendAction::Proved {
                request_id,
                rpc_id,
                result,
            } => {
                let SendFacts::Proved { rpc_pending } = facts else {
                    return mistold("Proved");
                };
                proved(ctx, request_id, rpc_id, result, rpc_pending)
            }
            WalletSendAction::Expired { deadline } => {
                let state = ctx.state_mut();
                if let Some(rpc_id) = state.expired(deadline) {
                    state.cancel(rpc_id);
                    terminal_rejection(ctx, rpc_id, TIMED_OUT.to_owned());
                }
            }
            WalletSendAction::Rejected { rpc_id, error } => {
                ctx.state_mut().release_owner(rpc_id);
                terminal_rejection(ctx, rpc_id, error);
            }
        }
    }

    fn handle(mut ctx: EffectContext<'_, Self>, effect: WalletSendEffect, _: &EffectMeta) {
        match effect {
            WalletSendEffect::Collect(request) => {
                let reply = ctx.reply::<Collected>();
                ctx.service().db.collect(request, reply);
            }
            WalletSendEffect::Prove(request) => {
                let reply = ctx.reply::<Proved>();
                ctx.service().prover.prove(request, reply);
            }
            WalletSendEffect::Arm { deadline } => {
                let reply = ctx.reply::<TimerFired>();
                ctx.service().timer.after(ANSWER_TIMEOUT, reply, deadline);
            }
        }
    }

    fn register(r: &mut ComponentRegistry<'_, Self>) {
        r.facts();
        r.event::<Collected>();
        r.event::<Proved>();
        r.event::<TimerFired>();
    }
}

impl Adapts<Collected> for WalletSend {
    fn adapt(event: Collected, port: &mut ActionPort<'_, Self>) {
        port.emit_action(WalletSendAction::PersistedPage {
            request: event.request,
            result: event.result,
        });
    }
}

impl Adapts<Proved> for WalletSend {
    fn adapt(event: Proved, port: &mut ActionPort<'_, Self>) {
        port.emit_action(WalletSendAction::Proved {
            request_id: event.request_id,
            rpc_id: event.rpc_id,
            result: event.result,
        });
    }
}

impl Adapts<TimerFired> for WalletSend {
    fn adapt(fired: TimerFired, port: &mut ActionPort<'_, Self>) {
        port.emit_action(WalletSendAction::Expired {
            deadline: fired.request,
        });
    }
}

type Ctx<'a> = ComponentContext<'a, WalletSend>;

/// The parent supplied another Action's facts.
fn mistold(action: &str) {
    bug_condition!("wallet send was told another Action's facts for {action}");
}

fn start(mut ctx: Ctx<'_>, rpc_id: RpcId, plan: StartPlan) {
    match plan {
        StartPlan::Noop => {}
        StartPlan::Reject { error, .. } => {
            ctx.state_mut().release_owner(rpc_id);
            terminal_rejection(ctx, rpc_id, error);
        }
        StartPlan::Collect {
            anchor_root,
            timestamp_ms,
            req,
            mempool_cursor,
        } => {
            if !ctx.state_mut().reserve_owner(rpc_id, req.from) {
                bug_condition!(rpc_id = rpc_id; "wallet-send owner reservation changed during reduction");
                return;
            }
            let request_id = ctx.new_request();
            let state = ctx.state_mut();
            match state.begin_collecting(
                request_id,
                rpc_id,
                anchor_root,
                timestamp_ms,
                req,
                mempool_cursor,
            ) {
                Ok(request) => collect(ctx, request),
                Err(error) => {
                    state.release_owner(rpc_id);
                    terminal_rejection(ctx, rpc_id, error);
                }
            }
        }
    }
}

fn persisted_page(
    mut ctx: Ctx<'_>,
    request: CollectRequest,
    result: Result<OwnedUtxosChunk, String>,
    guard: CollectionGuard,
    spent: &BTreeSet<Commitment>,
) {
    let state = ctx.state_mut();
    state.answered(Answer::Page(request.request_id));
    let gate = gate(state, request.rpc_id, request.request_id, guard);
    let Some(mut ctx) = pass(ctx, request.rpc_id, gate) else {
        return;
    };
    let Some(transition) = ctx
        .state_mut()
        .apply_persisted_chunk(&request, &result, spent)
    else {
        bug_condition!(rpc_id = request.rpc_id; "wallet-send persisted chunk correlation changed during reduction");
        return;
    };
    match transition {
        PersistedTransition::Collect(next) => collect(ctx, next),
        PersistedTransition::ScanMempool(request) => ctx
            .into_emitter()
            .emit_action(WalletSendAction::ScanMempool { request }),
        PersistedTransition::Hydrate {
            anchor_root,
            selection_error,
        } => ctx
            .into_emitter()
            .emit_output(WalletSendOutput::HydrationQuery {
                rpc_id: request.rpc_id,
                anchor_root,
                selection_error,
            }),
    }
}

fn mempool_page(
    mut ctx: Ctx<'_>,
    request: MempoolRequest,
    guard: CollectionGuard,
    chunk: Option<Result<OwnedOutputsChunk, OwnedOutputsReadError>>,
) {
    let gate = gate(ctx.state_mut(), request.rpc_id, request.request_id, guard);
    let Some(mut ctx) = pass(ctx, request.rpc_id, gate) else {
        return;
    };
    let Some(chunk) = chunk else {
        bug_condition!(rpc_id = request.rpc_id; "missing wallet-send mempool chunk context");
        return;
    };
    let chunk = match chunk {
        Ok(chunk) => chunk,
        Err(OwnedOutputsReadError::Stale) => {
            if ctx
                .state_mut()
                .finish_collecting(request.rpc_id, request.request_id)
            {
                ctx.into_emitter().emit_action(WalletSendAction::Start {
                    rpc_id: request.rpc_id,
                });
            }
            return;
        }
        Err(error) => {
            bug_condition!(rpc_id = request.rpc_id, error = error; "wallet-send mempool owner scan failed");
            if ctx
                .state_mut()
                .finish_collecting(request.rpc_id, request.request_id)
            {
                ctx.into_emitter().emit_action(WalletSendAction::Rejected {
                    rpc_id: request.rpc_id,
                    error: format!("wallet-send mempool owner scan failed: {error:?}"),
                });
            }
            return;
        }
    };
    let Some(transition) = ctx.state_mut().apply_mempool_chunk(&request, chunk) else {
        bug_condition!(rpc_id = request.rpc_id; "wallet-send mempool chunk correlation changed during reduction");
        return;
    };
    match transition {
        MempoolTransition::Continue => {}
        MempoolTransition::Prove(prove) => {
            let answer = Answer::Proof(prove.request_id);
            let deadline = await_answer(&mut ctx, prove.rpc_id, answer);
            let mut out = ctx.into_emitter();
            out.emit_effect(WalletSendEffect::Prove(prove));
            out.emit_effect(WalletSendEffect::Arm { deadline });
        }
        MempoolTransition::Hydrate {
            anchor_root,
            selection_error,
        } => ctx
            .into_emitter()
            .emit_output(WalletSendOutput::HydrationQuery {
                rpc_id: request.rpc_id,
                anchor_root,
                selection_error,
            }),
    }
}

fn proved(
    mut ctx: Ctx<'_>,
    request_id: RequestId,
    rpc_id: RpcId,
    result: Result<SubmittedTx, String>,
    rpc_pending: bool,
) {
    let state = ctx.state_mut();
    state.answered(Answer::Proof(request_id));
    if !state.finish_proving(rpc_id, request_id) {
        return;
    }
    // A deliberate limitation: the owner is released once the work is
    // queued, before the mempool admits it.
    state.release_owner(rpc_id);
    if !rpc_pending {
        return;
    }
    let tx = match result {
        Ok(tx) => tx,
        Err(error) => return terminal_rejection(ctx, rpc_id, error),
    };
    let tx_id = tx.hash;
    let mut out = ctx.into_emitter();
    out.emit_output(WalletSendOutput::HydrationForget { rpc_id });
    out.emit_output(WalletSendOutput::Submit(tx));
    out.emit_output(WalletSendOutput::Respond {
        rpc_id,
        response: SendResponse {
            queued: true,
            error: None,
            tx_id: Some(tx_id),
        },
    });
}

/// Asks for a persisted page, and waits for it.
fn collect(mut ctx: Ctx<'_>, request: CollectRequest) {
    let answer = Answer::Page(request.request_id);
    let deadline = await_answer(&mut ctx, request.rpc_id, answer);
    let mut out = ctx.into_emitter();
    out.emit_effect(WalletSendEffect::Collect(request));
    out.emit_effect(WalletSendEffect::Arm { deadline });
}

/// A deadline for an answer `rpc_id` now waits for, still to be armed.
fn await_answer(ctx: &mut Ctx<'_>, rpc_id: RpcId, answer: Answer) -> RequestId {
    let deadline = ctx.new_request();
    ctx.state_mut().await_answer(deadline, rpc_id, answer);
    deadline
}

/// What a collection guard leaves to do.
enum Gate {
    Go,
    Stop,
    Restart,
}

/// What a `Noop` or `Retry` guard does to the attempt.
fn gate(
    state: &mut WalletSendState,
    rpc_id: RpcId,
    request_id: RequestId,
    guard: CollectionGuard,
) -> Gate {
    match guard {
        CollectionGuard::Continue => Gate::Go,
        CollectionGuard::Noop => {
            if state.finish_collecting(rpc_id, request_id) {
                state.release_owner(rpc_id);
            }
            Gate::Stop
        }
        CollectionGuard::Retry if state.finish_collecting(rpc_id, request_id) => Gate::Restart,
        CollectionGuard::Retry => Gate::Stop,
    }
}

/// Applies a gate: the context back when the reducer goes on.
fn pass(ctx: Ctx<'_>, rpc_id: RpcId, gate: Gate) -> Option<Ctx<'_>> {
    match gate {
        Gate::Go => Some(ctx),
        Gate::Stop => None,
        Gate::Restart => {
            ctx.into_emitter()
                .emit_action(WalletSendAction::Start { rpc_id });
            None
        }
    }
}

/// Ends the send with an error: hydration is forgotten, the RPC answered.
fn terminal_rejection(ctx: Ctx<'_>, rpc_id: RpcId, error: String) {
    let mut out = ctx.into_emitter();
    out.emit_output(WalletSendOutput::HydrationForget { rpc_id });
    out.emit_output(WalletSendOutput::Respond {
        rpc_id,
        response: SendResponse::rejected(error),
    });
}
