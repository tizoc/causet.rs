//! The light node around wallet send: the root component, which holds the
//! rest of the node (the RPC requests, the chain's UTXO root, the mempool),
//! reads it to tell its children what they need of it (`send_facts`, a
//! hydration's peers and mempool spends), answers RPCs, and lowers its
//! children's Outputs: into its own Actions where it has something to decide
//! or record, straight to a sibling where it does not. Its children are
//! wallet send, partial-ledger sync (which hydrates a send that lacks data)
//! and the network layer, `Peers`.

use std::collections::{BTreeMap, BTreeSet};

use causet::*;
use serde::{Deserialize, Serialize};

use crate::domain::{
    BlockHash, Commitment, Root, RpcId, SendRequest, SendResponse, SubmittedTx, Utxo,
};
use crate::mempool::Mempool;
use crate::partial_ledger::{
    JobId, JobPhase, LedgerStores, PartialLedgerAction, PartialLedgerOutput, PartialLedgerState,
    PartialLedgerSync, Stage, Verifier,
};
use crate::peers::{Correlation, Peers, PeersAction, PeersOutput, PeersState, Wire};
use crate::state::{WalletSendState, validate_persisted_chunk};
use crate::wallet_send::{
    ANSWER_TIMEOUT, CollectionGuard, Prover, SendFacts, StartPlan, TIMED_OUT, UtxoDb, WalletSend,
    WalletSendAction, WalletSendOutput,
};

pub const WALLET_SEND: Child<Node, WalletSend> = Child::new("wallet_send");
pub const LEDGER: Child<Node, PartialLedgerSync> = Child::new("ledger");
pub const PEERS: Child<Node, Peers> = Child::new("peers");

/// An RPC's progress, as far as wallet send is concerned.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RpcStatus {
    Pending,
    /// Waiting for wallet-spend hydration.
    Syncing,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RpcRequest {
    pub req: SendRequest,
    pub status: RpcStatus,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeState {
    /// Pending wallet-send RPCs; answered ones are removed.
    pub rpc: BTreeMap<RpcId, RpcRequest>,
    /// The best tip's UTXO root.
    pub chain_root: Root,
    pub mempool: Mempool,
    pub wallet_send: WalletSendState,
    /// Partial-ledger sync: probes, the wallet cache, hydrations.
    pub ledger: PartialLedgerState,
    pub peers: PeersState,
    /// A deadline for every hydration a send waits for, by the deadline's
    /// own ID: armed as it begins, cleared as it ends. Wallet send keeps its
    /// own for pages and proofs, and can be waiting for one of those too (a
    /// hydration query still out while a restarted collection reads pages).
    pub deadlines: Pending<AwaitedHydration>,
}

/// A hydration a send waits for, by its query.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AwaitedHydration {
    pub rpc_id: RpcId,
    pub query: RequestId,
}

/// A map whose keys are not strings, saved as a list of pairs: JSON and
/// formats like it allow only string keys.
pub(crate) mod pairs {
    use std::collections::BTreeMap;

    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<K: Serialize, V: Serialize, S: Serializer>(
        map: &BTreeMap<K, V>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(map.iter())
    }

    pub fn deserialize<'de, K, V, D>(deserializer: D) -> Result<BTreeMap<K, V>, D::Error>
    where
        K: Deserialize<'de> + Ord,
        V: Deserialize<'de>,
        D: Deserializer<'de>,
    {
        Ok(Vec::<(K, V)>::deserialize(deserializer)?
            .into_iter()
            .collect())
    }
}

impl NodeState {
    pub fn new(tip: BlockHash, root: Root) -> Self {
        Self {
            rpc: BTreeMap::new(),
            chain_root: root,
            mempool: Mempool::new(tip, root),
            wallet_send: WalletSendState::default(),
            ledger: PartialLedgerState::default(),
            peers: PeersState::default(),
            deadlines: Pending::new(),
        }
    }

    /// Whether the send's hydration is probing or storing.
    pub fn hydrating(&self, rpc_id: RpcId) -> bool {
        self.ledger
            .hydrations
            .get(&rpc_id)
            .is_some_and(|h| !matches!(h.stage, Stage::Waiting { .. }))
    }

    /// Whether the RPC is still waiting for its answer.
    pub fn rpc_pending(&self, rpc_id: RpcId) -> bool {
        self.rpc.contains_key(&rpc_id)
    }

    /// The children's invariants; that every hydration deadline is for one a
    /// send still waits for; that no send works while its hydration probes or
    /// stores; and that every probe out is a request the network has
    /// outstanding.
    pub fn invariants(&self) -> Result<(), String> {
        self.wallet_send.invariants()?;
        self.ledger.invariants()?;
        self.peers.invariants()?;
        for awaited in self.deadlines.values() {
            if self.ledger.hydration_query(awaited.rpc_id) != Some(awaited.query) {
                return Err(format!("a deadline outlived its hydration: {awaited:?}"));
            }
        }
        if let Some(rpc_id) = self.wallet_send.working().find(|r| self.hydrating(*r)) {
            return Err(format!("{rpc_id:?} works while its hydration is out"));
        }
        for (job, probe) in &self.ledger.jobs {
            if let JobPhase::Pending { request_id } = probe.phase {
                let outstanding = self.peers.outstanding.get(&request_id);
                if outstanding.map(|o| (o.peer, o.correlation))
                    != Some((probe.peer, Correlation(job.0)))
                {
                    return Err(format!(
                        "{job:?} waits on {request_id:?}, which the network does not have out"
                    ));
                }
            }
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// The node's Services: the RPC transport, and its children's: wallet send's
// UTXO database and prover, partial-ledger sync's network, verifier and
// stores.

pub trait Responder: Send {
    fn respond(&mut self, rpc_id: RpcId, response: SendResponse);
}

/// The Services of every component of the node.
pub struct NodeServices {
    /// Reads the proved UTXOs partial-ledger sync stored.
    pub db: Box<dyn UtxoDb>,
    pub prover: Box<dyn Prover>,
    pub responder: Box<dyn Responder>,
    pub wire: Box<dyn Wire>,
    pub verifier: Box<dyn Verifier>,
    pub stores: Box<dyn LedgerStores>,
    /// The answer deadlines, the network's timeouts, hydration's retries.
    pub timer: Timer,
}

// ---------------------------------------------------------------------------
// The root

#[derive(Debug, Action)]
#[causet(type = "node.action")]
pub enum NodeAction {
    /// A wallet-send RPC arrives, and wallet send starts on it.
    Send {
        rpc_id: RpcId,
        req: SendRequest,
    },
    Cancel {
        rpc_id: RpcId,
    },
    /// The heartbeat.
    CheckTimeouts,
    /// A hydration's deadline fired: if its send still waits on it, the send
    /// gives up.
    Expired {
        deadline: RequestId,
    },
    /// Lowered from wallet send, as `Submit` and `Respond` are.
    HydrationQuery {
        rpc_id: RpcId,
        anchor_root: Root,
        selection_error: String,
    },
    /// Lowered from partial-ledger sync: a hydration began, or ended.
    HydrationBegan {
        rpc_id: RpcId,
        query: RequestId,
    },
    HydrationEnded {
        rpc_id: RpcId,
        /// Why it cannot be tried again, if it cannot.
        error: Option<String>,
    },
    Submit(SubmittedTx),
    Respond {
        rpc_id: RpcId,
        response: SendResponse,
    },
    /// The world: a transaction enters the mempool, a new tip, the mempool
    /// alone moving to a new tip, an RPC whose client went away unanswered.
    MempoolTx {
        inputs: Vec<Commitment>,
        outputs: Vec<Utxo>,
    },
    NewTip {
        tip: BlockHash,
        root: Root,
    },
    MempoolTip {
        tip: BlockHash,
    },
    /// Test only: drops an RPC without answering it, which the node itself
    /// never does.
    RpcGone {
        rpc_id: RpcId,
    },
}

#[derive(Debug, Effect)]
#[causet(type = "node.effect")]
pub enum NodeEffect {
    Respond {
        rpc_id: RpcId,
        response: SendResponse,
    },
    Arm {
        deadline: RequestId,
    },
}

pub struct Node;

impl Component for Node {
    type State = NodeState;
    type Service = NodeServices;
    type Action = NodeAction;
    type Effect = NodeEffect;
    type Output = Never;

    fn is_enabled(state: &NodeState, action: &NodeAction, _: Timestamp) -> bool {
        match action {
            NodeAction::Send { rpc_id, .. } => !state.rpc.contains_key(rpc_id),
            NodeAction::Cancel { rpc_id } => state.wallet_send.has_work(*rpc_id),
            _ => true,
        }
    }

    fn reduce(mut ctx: ComponentContext<'_, Self>, action: NodeAction, _: &ActionMeta) {
        match action {
            NodeAction::Send { rpc_id, req } => {
                ctx.state_mut().rpc.insert(
                    rpc_id,
                    RpcRequest {
                        req,
                        status: RpcStatus::Pending,
                    },
                );
                ctx.into_emitter()
                    .to_child(WALLET_SEND, WalletSendAction::Start { rpc_id });
            }
            NodeAction::Cancel { rpc_id } => {
                // Nothing of the cancelled work is awaited any more.
                hydration_ended(ctx.state_mut(), rpc_id);
                ctx.reduce_child(WALLET_SEND, WalletSendAction::Cancel { rpc_id });
            }
            NodeAction::CheckTimeouts => ctx
                .into_emitter()
                .to_child(WALLET_SEND, WalletSendAction::ContinueScans),
            NodeAction::Expired { deadline } => {
                // A hydration that ended in time cleared its deadline: stale.
                let Some(awaited) = ctx.state_mut().deadlines.take(deadline) else {
                    return;
                };
                let AwaitedHydration { rpc_id, query } = awaited;
                if ctx.state().ledger.hydration_query(rpc_id) != Some(query) {
                    return;
                }
                ctx.reduce_child(WALLET_SEND, WalletSendAction::Cancel { rpc_id });
                let response = SendResponse::rejected(TIMED_OUT.to_owned());
                ctx.into_emitter()
                    .emit_action(NodeAction::Respond { rpc_id, response });
            }
            NodeAction::HydrationQuery {
                rpc_id,
                anchor_root,
                selection_error,
            } => {
                let query = hydration_query(ctx.state(), rpc_id, anchor_root, selection_error);
                ctx.reduce_child(LEDGER, query);
            }
            // The send is syncing, and waits for the hydration at most
            // `ANSWER_TIMEOUT`.
            NodeAction::HydrationBegan { rpc_id, query } => {
                let deadline = ctx.new_request();
                let state = ctx.state_mut();
                if let Some(rpc) = state.rpc.get_mut(&rpc_id) {
                    rpc.status = RpcStatus::Syncing;
                }
                let awaited = AwaitedHydration { rpc_id, query };
                state.deadlines.insert(deadline, awaited);
                ctx.into_emitter().emit_effect(NodeEffect::Arm { deadline });
            }
            NodeAction::HydrationEnded { rpc_id, error } => {
                hydration_ended(ctx.state_mut(), rpc_id);
                if ctx.state().rpc_pending(rpc_id) {
                    let next = match error {
                        None => WalletSendAction::Start { rpc_id },
                        Some(error) => WalletSendAction::Rejected { rpc_id, error },
                    };
                    ctx.into_emitter().to_child(WALLET_SEND, next);
                }
            }
            NodeAction::Submit(tx) => ctx.state_mut().mempool.submit(&tx),
            // The answer finishes the RPC: the request goes, and wallet send
            // is told to cancel whatever it still holds for it.
            NodeAction::Respond { rpc_id, response } => {
                hydration_ended(ctx.state_mut(), rpc_id);
                if ctx.state_mut().rpc.remove(&rpc_id).is_some() {
                    let mut out = ctx.into_emitter();
                    out.emit_effect(NodeEffect::Respond { rpc_id, response });
                    out.emit_action(NodeAction::Cancel { rpc_id });
                }
            }
            NodeAction::MempoolTx { inputs, outputs } => {
                ctx.state_mut().mempool.accept(&inputs, &outputs)
            }
            NodeAction::NewTip { tip, root } => {
                let state = ctx.state_mut();
                state.chain_root = root;
                state.mempool.set_tip(tip);
                state.mempool.tip_root = root;
            }
            NodeAction::MempoolTip { tip } => ctx.state_mut().mempool.set_tip(tip),
            NodeAction::RpcGone { rpc_id } => {
                ctx.state_mut().rpc.remove(&rpc_id);
            }
        }
    }

    fn handle(mut ctx: EffectContext<'_, Self>, effect: NodeEffect, _: &EffectMeta) {
        match effect {
            NodeEffect::Respond { rpc_id, response } => {
                ctx.service().responder.respond(rpc_id, response)
            }
            NodeEffect::Arm { deadline } => {
                let reply = ctx.reply::<TimerFired>();
                ctx.service().timer.after(ANSWER_TIMEOUT, reply, deadline);
            }
        }
    }

    fn register(r: &mut ComponentRegistry<'_, Self>) {
        r.child(WALLET_SEND, lens!(NodeState => wallet_send))
            .service(Lens::identity())
            .admit(may_send)
            .facts(send_facts)
            .on_output(lower_wallet_send)
            .bind();
        r.child(LEDGER, lens!(NodeState => ledger))
            .service(Lens::identity())
            .on_output(lower_ledger)
            .bind();
        r.child(PEERS, lens!(NodeState => peers))
            .service(Lens::identity())
            .on_output(lower_peers)
            .bind();
        r.event::<TimerFired>();
    }
}

impl Adapts<TimerFired> for Node {
    fn adapt(fired: TimerFired, port: &mut ActionPort<'_, Self>) {
        port.emit_action(NodeAction::Expired {
            deadline: fired.request,
        });
    }
}

/// A send's hydration ended: its deadline goes.
fn hydration_ended(state: &mut NodeState, rpc_id: RpcId) {
    state
        .deadlines
        .retain(|_, awaited| awaited.rpc_id != rpc_id);
}

/// A hydration query, with what partial-ledger sync cannot read itself: the
/// send's owner and amount, whether it is pending, the peers serving its
/// anchor root, and which of the owner's known UTXOs the mempool spends.
pub fn hydration_query(
    state: &NodeState,
    rpc_id: RpcId,
    anchor_root: Root,
    selection_error: String,
) -> PartialLedgerAction {
    let rpc = state.rpc.get(&rpc_id);
    let (owner, required) = rpc.map_or((crate::domain::Owner(0), 0), |rpc| {
        let fee = rpc.req.fee.unwrap_or(0);
        (rpc.req.from, rpc.req.amount.saturating_add(fee))
    });
    let spent = state
        .ledger
        .cache
        .get(&owner)
        .map_or_else(BTreeSet::new, |entries| {
            entries
                .values()
                .map(|entry| entry.commitment)
                .filter(|commitment| state.mempool.has_spend(commitment))
                .collect()
        });
    PartialLedgerAction::Query {
        rpc_id,
        anchor_root,
        selection_error,
        owner,
        required,
        rpc_pending: rpc.is_some(),
        serving: state.peers.serving(anchor_root),
        spent,
    }
}

fn lower_wallet_send(
    _: Child<Node, WalletSend>,
    output: WalletSendOutput,
    port: &mut ActionPort<'_, Node>,
) {
    match output {
        WalletSendOutput::HydrationQuery {
            rpc_id,
            anchor_root,
            selection_error,
        } => port.emit_action(NodeAction::HydrationQuery {
            rpc_id,
            anchor_root,
            selection_error,
        }),
        WalletSendOutput::HydrationForget { rpc_id } => {
            port.to_child(LEDGER, PartialLedgerAction::Forget { rpc_id })
        }
        WalletSendOutput::Submit(tx) => port.emit_action(NodeAction::Submit(tx)),
        WalletSendOutput::Respond { rpc_id, response } => {
            port.emit_action(NodeAction::Respond { rpc_id, response })
        }
    }
}

fn lower_ledger(
    _: Child<Node, PartialLedgerSync>,
    output: PartialLedgerOutput,
    port: &mut ActionPort<'_, Node>,
) {
    match output {
        PartialLedgerOutput::Request { job, peer, request } => port.to_child(
            PEERS,
            PeersAction::Request {
                peer,
                correlation: Correlation(job.0),
                request,
            },
        ),
        PartialLedgerOutput::Syncing { rpc_id, query } => {
            port.emit_action(NodeAction::HydrationBegan { rpc_id, query })
        }
        PartialLedgerOutput::Retry { rpc_id } => port.emit_action(NodeAction::HydrationEnded {
            rpc_id,
            error: None,
        }),
        PartialLedgerOutput::Rejected { rpc_id, error } => {
            port.emit_action(NodeAction::HydrationEnded {
                rpc_id,
                error: Some(error),
            })
        }
    }
}

/// The network's answers are partial-ledger sync's.
fn lower_peers(_: Child<Node, Peers>, output: PeersOutput, port: &mut ActionPort<'_, Node>) {
    let action = match output {
        PeersOutput::Started {
            correlation,
            peer,
            request_id,
            request,
        } => PartialLedgerAction::Started {
            job: JobId(correlation.0),
            peer,
            request_id,
            request,
        },
        PeersOutput::Answered {
            correlation,
            peer,
            request_id,
            answer,
        } => PartialLedgerAction::Answered {
            job: JobId(correlation.0),
            peer,
            request_id,
            answer,
        },
        PeersOutput::Failed {
            correlation,
            peer,
            request_id,
            error,
        } => PartialLedgerAction::Failed {
            job: JobId(correlation.0),
            peer,
            request_id,
            error,
        },
        PeersOutput::Refused { correlation, peer } => PartialLedgerAction::Refused {
            job: JobId(correlation.0),
            peer,
        },
        PeersOutput::Gone { peer } => PartialLedgerAction::PeerGone { peer },
    };
    port.to_child(LEDGER, action);
}

/// What wallet send's own State cannot say of a start. Not while the send's
/// probe is out or its results are being stored: a collection started then
/// would outlive the hydration, whose own retry would then be refused.
fn may_send(node: &NodeState, action: &WalletSendAction, _: Timestamp) -> bool {
    match action {
        WalletSendAction::Start { rpc_id } => node.rpc_pending(*rpc_id) && !node.hydrating(*rpc_id),
        _ => true,
    }
}

/// What wallet send is told of the rest of the node.
fn send_facts(node: &NodeState, action: &WalletSendAction, now: Timestamp) -> SendFacts {
    match action {
        WalletSendAction::Start { rpc_id } => SendFacts::Start(plan_start(node, *rpc_id, now)),
        WalletSendAction::PersistedPage { request, result } => {
            let guard = collection_guard(node, request.rpc_id, request.request_id);
            let spent = match result {
                Ok(chunk)
                    if guard == CollectionGuard::Continue
                        && validate_persisted_chunk(request, chunk).is_ok() =>
                {
                    let commitments = chunk.utxos.iter().map(|(c, _)| *c);
                    commitments.filter(|c| node.mempool.has_spend(c)).collect()
                }
                _ => BTreeSet::new(),
            };
            SendFacts::Page { guard, spent }
        }
        WalletSendAction::ScanMempool { request } => {
            let guard = collection_guard(node, request.rpc_id, request.request_id);
            let chunk = (guard == CollectionGuard::Continue).then(|| {
                node.mempool.owned_outputs_chunk(
                    request.cursor,
                    request.max_scan_positions as usize,
                    request.max_matches as usize,
                )
            });
            SendFacts::MempoolPage { guard, chunk }
        }
        WalletSendAction::Proved { rpc_id, .. } => SendFacts::Proved {
            rpc_pending: node.rpc_pending(*rpc_id),
        },
        WalletSendAction::Cancel { .. }
        | WalletSendAction::ContinueScans
        | WalletSendAction::Expired { .. }
        | WalletSendAction::Rejected { .. } => SendFacts::None,
    }
}

/// What `Start` will do, read from the node.
pub fn plan_start(state: &NodeState, rpc_id: RpcId, time: Timestamp) -> StartPlan {
    let Some(rpc) = state.rpc.get(&rpc_id) else {
        bug_condition!(rpc_id = rpc_id; "rpc not found in wallet-send start");
        return StartPlan::Noop;
    };
    let req = rpc.req.clone();
    // One send per owner: a concurrent send is rejected rather than given
    // its own inputs.
    if !state.wallet_send.owner_is_available(rpc_id, req.from) {
        return StartPlan::Reject {
            error: format!("wallet send already pending for owner {:?}", req.from),
            req,
        };
    }
    if req.amount == 0 {
        return StartPlan::Reject {
            req,
            error: "amount must be greater than zero".to_owned(),
        };
    }
    if req.amount.checked_add(req.fee.unwrap_or(0)).is_none() {
        return StartPlan::Reject {
            req,
            error: "amount+fee overflow".to_owned(),
        };
    }
    StartPlan::Collect {
        anchor_root: state.chain_root,
        timestamp_ms: time / 1_000_000,
        mempool_cursor: state.mempool.begin_owned_scan(req.from),
        req,
    }
}

/// Whether a collection may go on, read from the node.
pub fn collection_guard(
    state: &NodeState,
    rpc_id: RpcId,
    request_id: RequestId,
) -> CollectionGuard {
    let Some(rpc) = state.rpc.get(&rpc_id) else {
        return CollectionGuard::Noop;
    };
    if !state
        .wallet_send
        .collection_matches_rpc_request(rpc_id, request_id, &rpc.req)
    {
        return CollectionGuard::Noop;
    }
    let Some((anchor_root, cursor)) = state.wallet_send.collection_pins(rpc_id, request_id) else {
        return CollectionGuard::Noop;
    };
    if state.chain_root != anchor_root
        || state.mempool.tip_root != anchor_root
        || state.mempool.validate_cursor(&cursor).is_err()
    {
        return CollectionGuard::Retry;
    }
    CollectionGuard::Continue
}
