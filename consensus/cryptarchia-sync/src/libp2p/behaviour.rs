use core::future::ready;
use std::{
    mem,
    task::{Context, Poll},
};
#[cfg(feature = "testing-era-boundaries")]
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use educe::Educe;
use futures::{AsyncWriteExt as _, FutureExt as _, StreamExt as _, future::BoxFuture};
use lb_core::header::HeaderId;
use lb_log_targets::cryptarchia;
use libp2p::{
    Multiaddr, PeerId, Stream as Libp2pStream, Stream, StreamProtocol,
    core::{Endpoint, transport::PortUse},
    futures::stream::FuturesUnordered,
    swarm::{
        ConnectionDenied, ConnectionHandler, ConnectionId, FromSwarm, NetworkBehaviour,
        THandlerInEvent, ToSwarm,
    },
};
use libp2p_stream::{Behaviour as StreamBehaviour, Control, IncomingStreams};
use tokio::sync::{mpsc, mpsc::Sender, oneshot};
#[cfg(feature = "testing-era-boundaries")]
use tokio::time::sleep;
use tracing::{debug, error, warn};

#[cfg(feature = "testing-era-boundaries")]
use crate::libp2p::provider::EraBoundaryResponseHold;
#[cfg(feature = "testing-era-boundaries")]
use crate::libp2p::testing::{RequestEvidence, timestamp_unix_ms, timestamp_unix_ns};
#[cfg(feature = "testing-era-boundaries")]
use crate::observation::{self, Observation};
use crate::{
    BlocksProviderResponse, BlocksRequest, TipProviderResponse,
    config::Config,
    libp2p::{
        behaviour::old_era::OldEra,
        downloader::Downloader,
        errors::ChainSyncError,
        messages::{AdditionalBlocks, RequestMessage, max_blocks_response_size},
        provider::{Provider, ReceivedRequest},
    },
    messages::{SerialisedBlock, TipResponse},
};

mod old_era;

type SendingBlocksRequestFuture = BoxFuture<'static, Result<BlocksResponseReader, ChainSyncError>>;

type SendingTipRequestFuture = BoxFuture<'static, Result<TipResponseReader, ChainSyncError>>;

type ReceivingBlocksResponseFuture = BoxFuture<'static, Result<(), ChainSyncError>>;

type ReceivingTipResponseFuture = BoxFuture<'static, Result<(), ChainSyncError>>;

type SendingBlocksResponseFuture = BoxFuture<'static, Result<(), ChainSyncError>>;

type SendingTipResponseFuture = BoxFuture<'static, Result<(), ChainSyncError>>;

type ReceivingRequestFuture = BoxFuture<'static, Result<ReceivedRequest, ChainSyncError>>;

const LOG_TARGET: &str = cryptarchia::sync::libp2p::REQUESTS;

pub type BoxedStream<T> = Box<dyn futures::Stream<Item = T> + Send + Unpin>;

type ToSwarmEvent = ToSwarm<
    <Behaviour as NetworkBehaviour>::ToSwarm,
    <<Behaviour as NetworkBehaviour>::ConnectionHandler as ConnectionHandler>::FromBehaviour,
>;

/// Resources to read and deliver the response to a [`BlocksRequest`] just sent.
pub struct BlocksResponseReader {
    pub peer_id: PeerId,
    pub stream: Libp2pStream,
    pub reply_channel: oneshot::Sender<BoxedStream<Result<SerialisedBlock, ChainSyncError>>>,
    #[cfg(feature = "testing-era-boundaries")]
    pub evidence: Option<RequestEvidence>,
}

impl BlocksResponseReader {
    pub const fn new(
        peer_id: PeerId,
        stream: Stream,
        reply_channel: oneshot::Sender<BoxedStream<Result<SerialisedBlock, ChainSyncError>>>,
        #[cfg(feature = "testing-era-boundaries")] evidence: Option<RequestEvidence>,
    ) -> Self {
        Self {
            peer_id,
            stream,
            reply_channel,
            #[cfg(feature = "testing-era-boundaries")]
            evidence,
        }
    }
}

/// Resources to read and deliver the response to a [`RequestMessage::Tip`] just
/// sent.
pub struct TipResponseReader {
    pub peer_id: PeerId,
    pub stream: Libp2pStream,
    pub reply_channel: oneshot::Sender<Result<TipResponse, ChainSyncError>>,
}

impl TipResponseReader {
    pub const fn new(
        peer_id: PeerId,
        stream: Stream,
        reply_channel: oneshot::Sender<Result<TipResponse, ChainSyncError>>,
    ) -> Self {
        Self {
            peer_id,
            stream,
            reply_channel,
        }
    }
}

#[derive(Clone, Educe)]
#[educe(Debug)]
pub enum Event {
    BlocksRequest {
        /// Return blocks up to `target_block`.
        target_block: HeaderId,
        /// The requester's canonical chain tip.
        requester_tip: HeaderId,
        /// The latest immutable block.
        latest_immutable_block: HeaderId,
        /// The list of additional blocks that the requester has.
        additional_blocks: AdditionalBlocks,
        /// Channel to send blocks to the service.
        #[educe(Debug(ignore))]
        reply_sender: Sender<BlocksProviderResponse>,
    },
    TipRequest {
        /// Channel to send the latest tip to the service.
        #[educe(Debug(ignore))]
        reply_sender: Sender<TipProviderResponse>,
    },
}

pub struct Behaviour {
    /// The stream behavior to handle actual networking.
    stream_behaviour: StreamBehaviour,
    /// The chain sync over the protocol spoken now.
    sync_protocol_state: SyncProtocolState,
    /// The chain sync over the protocol of the era before, until the end of
    /// its transition period.
    old_era: Option<OldEra>,
    /// Configuration for the behaviour.
    config: Config,
    /// The protocol active when the optional one-shot hold was configured.
    #[cfg(feature = "testing-era-boundaries")]
    testing_hold_protocol: Option<StreamProtocol>,
    /// Shared across era states so the hold can only claim one request.
    #[cfg(feature = "testing-era-boundaries")]
    testing_hold_claimed: Arc<AtomicBool>,
    /// The largest response that carries a block: one that carries the largest
    /// block of any era. Chain-sync is fork digest-bound, but it serves blocks
    /// of all eras, so the maximum needs to take that into account.
    max_blocks_response_size: usize,
}

/// The chain sync over one protocol: the streams of the protocol it accepts,
/// and the requests and responses under way on it.
struct SyncProtocolState {
    /// Control to open streams to peers.
    control: Control,
    /// A handle to listen to incoming stream requests.
    incoming_streams: IncomingStreams,
    /// The requests and responses under way on the protocol.
    ongoing_requests: OngoingRequests,
    /// Protocol name.
    protocol_name: StreamProtocol,
}

/// The requests and responses under way on one protocol, in either direction.
struct OngoingRequests {
    /// Futures for reading incoming requests. This is common to both tip and
    /// block because initially we don't know which request we receive over
    /// stream. After reading the request, we use dedicated `FuturesUnordered`,
    /// either `sending_blocks_responses` or `sending_tip_responses`.
    receiving_requests: FuturesUnordered<ReceivingRequestFuture>,
    /// Futures for sending block download requests. After the request is
    /// sent, the response is handled by `receiving_blocks_responses`.
    sending_blocks_requests: FuturesUnordered<SendingBlocksRequestFuture>,
    /// Futures for handing the blocks response of locally initiated block
    /// downloads to the requester, as a stream read lazily from the peer.
    receiving_blocks_responses: FuturesUnordered<ReceivingBlocksResponseFuture>,
    /// Futures for managing the progress of externally initiated block
    /// downloads.
    sending_blocks_responses: FuturesUnordered<SendingBlocksResponseFuture>,
    /// Futures for sending tip requests. After the request is
    /// sent, the response is handled by `receiving_tip_responses`.
    sending_tip_requests: FuturesUnordered<SendingTipRequestFuture>,
    /// Futures for managing the progress of locally initiated tip requests.
    receiving_tip_responses: FuturesUnordered<ReceivingTipResponseFuture>,
    /// Futures for managing the progress of externally initiated tip
    /// requests.
    sending_tip_responses: FuturesUnordered<SendingTipResponseFuture>,
    /// Futures for closing rejected incoming streams. Only pushed to by
    /// `reject_incoming_stream`.
    incoming_streams_to_close: FuturesUnordered<BoxFuture<'static, ()>>,
    /// Waker to notify the behaviour when `request_tip` or
    /// `request_blocks` is called.
    waker: Option<std::task::Waker>,
    /// Configuration for the behaviour.
    config: Config,
    /// The largest response that carries a block.
    max_blocks_response_size: usize,
    /// Protocol name for accepted inbound and outbound requests.
    #[cfg(feature = "testing-era-boundaries")]
    protocol_name: StreamProtocol,
    #[cfg(feature = "testing-era-boundaries")]
    local_peer_id: PeerId,
    #[cfg(feature = "testing-era-boundaries")]
    testing_hold_protocol: Option<StreamProtocol>,
    #[cfg(feature = "testing-era-boundaries")]
    testing_hold_claimed: Arc<AtomicBool>,
}

impl Behaviour {
    /// A chain sync speaking `protocol_name` that carries blocks of up to
    /// `max_block_size` bytes in their canonical encoding: the largest block
    /// of any era of the chain, since a node syncs the blocks of every era.
    ///
    /// # Panics
    ///
    /// If a response carrying a block of `max_block_size` bytes is larger than
    /// the largest message the network carries.
    #[must_use]
    pub fn new(
        #[cfg(feature = "testing-era-boundaries")] local_peer_id: PeerId,
        protocol_name: StreamProtocol,
        config: Config,
        max_block_size: usize,
    ) -> Self {
        let max_blocks_response_size = max_blocks_response_size(max_block_size);
        assert!(
            max_blocks_response_size <= lb_utils::net::MAX_WIRE_MESSAGE_SIZE,
            "A response carrying a block of {max_block_size} bytes is larger than the largest network message."
        );
        let stream_behaviour = StreamBehaviour::new();
        #[cfg(feature = "testing-era-boundaries")]
        let testing_hold_protocol = config
            .testing_era_boundaries
            .as_ref()
            .and_then(|settings| settings.hold_provider_after_blocks)
            .map(|_| protocol_name.clone());
        #[cfg(feature = "testing-era-boundaries")]
        let testing_hold_claimed = Arc::new(AtomicBool::new(false));
        let sync_protocol_state = SyncProtocolState::new(
            stream_behaviour.new_control(),
            protocol_name,
            config.clone(),
            max_blocks_response_size,
            #[cfg(feature = "testing-era-boundaries")]
            local_peer_id,
            #[cfg(feature = "testing-era-boundaries")]
            testing_hold_protocol.clone(),
            #[cfg(feature = "testing-era-boundaries")]
            Arc::clone(&testing_hold_claimed),
        );
        Self {
            stream_behaviour,
            sync_protocol_state,
            old_era: None,
            config,
            #[cfg(feature = "testing-era-boundaries")]
            testing_hold_protocol,
            #[cfg(feature = "testing-era-boundaries")]
            testing_hold_claimed,
            max_blocks_response_size,
        }
    }

    /// Starts a new era, whose chain sync speaks `new_era_protocol_name`.
    ///
    /// The chain sync of the era before becomes the old era until
    /// [`Self::finish_era_transition`]: its protocol is refused from now on, but
    /// the requests and responses already under way on it run to completion,
    /// and every request started from now on goes over the new protocol. An old
    /// era still open by then is ended first: its transition period is over,
    /// and only the report of its end went missing.
    pub fn start_new_era(&mut self, new_era_protocol_name: StreamProtocol) {
        if new_era_protocol_name == self.sync_protocol_state.protocol_name {
            return;
        }
        if self.old_era.is_some() {
            warn!(
                target: LOG_TARGET,
                "The end of the previous era's transition period was never reported; ending it now"
            );
        }
        self.finish_era_transition();
        #[cfg(feature = "testing-era-boundaries")]
        if self.config.testing_era_boundaries.is_some() {
            if observation::node_journal_is_active() {
                observation::emit(Observation::EraRotationStarted {
                    previous_protocol: self.sync_protocol_state.protocol_name.to_string(),
                    new_protocol: new_era_protocol_name.to_string(),
                    pending_provider_responses: u64::try_from(
                        self.sync_protocol_state
                            .ongoing_requests
                            .sending_blocks_responses
                            .len(),
                    )
                    .expect("request count fits u64"),
                });
            }
            tracing::info!(
                target: LOG_TARGET,
                era_transition_event = "era_rotation_started",
                timestamp_unix_ms = timestamp_unix_ms(),
                    timestamp_unix_ns = timestamp_unix_ns(),
                previous_protocol = %self.sync_protocol_state.protocol_name,
                new_protocol = %new_era_protocol_name,
                pending_provider_responses = self
                    .sync_protocol_state
                    .ongoing_requests
                    .sending_blocks_responses
                    .len(),
                "era-boundary experiment observed a chain-sync era rotation"
            );
        }
        #[cfg(feature = "testing-era-boundaries")]
        let local_peer_id = self.sync_protocol_state.ongoing_requests.local_peer_id;
        let previous_sync_state = mem::replace(
            &mut self.sync_protocol_state,
            SyncProtocolState::new(
                self.stream_behaviour.new_control(),
                new_era_protocol_name,
                self.config.clone(),
                self.max_blocks_response_size,
                #[cfg(feature = "testing-era-boundaries")]
                local_peer_id,
                #[cfg(feature = "testing-era-boundaries")]
                self.testing_hold_protocol.clone(),
                #[cfg(feature = "testing-era-boundaries")]
                Arc::clone(&self.testing_hold_claimed),
            ),
        );
        // Switch to the new sync protocol right away by notifying the waker to
        // poll the swarm.
        previous_sync_state.ongoing_requests.try_notify_waker();
        self.old_era = Some(OldEra::new(previous_sync_state));
        #[cfg(feature = "testing-era-boundaries")]
        if self.config.testing_era_boundaries.is_some() && observation::node_journal_is_active() {
            observation::emit(Observation::EraRotationCompleted {
                new_protocol: self.sync_protocol_state.protocol_name.to_string(),
            });
        }
    }

    /// Ends the transition period of the old era: the requests and responses
    /// still under way on its protocol are dropped. The connections stay open,
    /// since the new era's chain sync and the other protocols run over them
    /// too.
    pub fn finish_era_transition(&mut self) {
        #[cfg(feature = "testing-era-boundaries")]
        if let Some(old_era) = &self.old_era
            && self.config.testing_era_boundaries.is_some()
        {
            if observation::node_journal_is_active() {
                observation::emit(Observation::EraTransitionExpired {
                    old_protocol: old_era.protocol_name().to_string(),
                    pending_provider_responses: u64::try_from(old_era.pending_provider_responses())
                        .expect("request count fits u64"),
                });
            }
            tracing::info!(
                target: LOG_TARGET,
                era_transition_event = "era_transition_expired",
                timestamp_unix_ms = timestamp_unix_ms(),
                    timestamp_unix_ns = timestamp_unix_ns(),
                old_protocol = %old_era.protocol_name(),
                pending_provider_responses = old_era.pending_provider_responses(),
                "era-boundary experiment observed old-era request expiry"
            );
        }
        self.old_era = None;
    }

    pub fn request_tip(
        &self,
        peer_id: PeerId,
        reply_sender: oneshot::Sender<Result<TipResponse, ChainSyncError>>,
    ) {
        self.sync_protocol_state.request_tip(peer_id, reply_sender);
    }

    pub fn request_blocks(
        &self,
        peer_id: PeerId,
        target_block: HeaderId,
        local_tip: HeaderId,
        latest_immutable_block: HeaderId,
        additional_blocks: AdditionalBlocks,
        reply_sender: oneshot::Sender<BoxedStream<Result<SerialisedBlock, ChainSyncError>>>,
    ) {
        self.sync_protocol_state.request_blocks(
            peer_id,
            target_block,
            local_tip,
            latest_immutable_block,
            additional_blocks,
            reply_sender,
        );
    }
}

impl SyncProtocolState {
    fn new(
        mut control: Control,
        protocol_name: StreamProtocol,
        config: Config,
        max_blocks_response_size: usize,
        #[cfg(feature = "testing-era-boundaries")] local_peer_id: PeerId,
        #[cfg(feature = "testing-era-boundaries")] testing_hold_protocol: Option<StreamProtocol>,
        #[cfg(feature = "testing-era-boundaries")] testing_hold_claimed: Arc<AtomicBool>,
    ) -> Self {
        let incoming_streams = control
            .accept(protocol_name.clone())
            .expect("Failed to accept incoming streams for sync protocol");
        Self {
            control,
            incoming_streams,
            ongoing_requests: OngoingRequests::new(
                config,
                max_blocks_response_size,
                #[cfg(feature = "testing-era-boundaries")]
                protocol_name.clone(),
                #[cfg(feature = "testing-era-boundaries")]
                local_peer_id,
                #[cfg(feature = "testing-era-boundaries")]
                testing_hold_protocol,
                #[cfg(feature = "testing-era-boundaries")]
                testing_hold_claimed,
            ),
            protocol_name,
        }
    }

    fn request_tip(
        &self,
        peer_id: PeerId,
        reply_sender: oneshot::Sender<Result<TipResponse, ChainSyncError>>,
    ) {
        let mut control = self.control.clone();
        let protocol_name = self.protocol_name.clone();

        self.ongoing_requests.sending_tip_requests.push(
            async move {
                Downloader::send_tip_request(peer_id, &mut control, protocol_name, reply_sender)
                    .await
            }
            .boxed(),
        );

        self.ongoing_requests.try_notify_waker();
    }

    fn request_blocks(
        &self,
        peer_id: PeerId,
        target_block: HeaderId,
        local_tip: HeaderId,
        latest_immutable_block: HeaderId,
        additional_blocks: AdditionalBlocks,
        reply_sender: oneshot::Sender<BoxedStream<Result<SerialisedBlock, ChainSyncError>>>,
    ) {
        let control = self.control.clone();
        let request = BlocksRequest::new(
            target_block,
            local_tip,
            latest_immutable_block,
            additional_blocks,
        );
        let protocol_name = self.protocol_name.clone();
        #[cfg(feature = "testing-era-boundaries")]
        let evidence = self
            .ongoing_requests
            .config
            .testing_era_boundaries
            .as_ref()
            .map(|_| {
                RequestEvidence::new(
                    peer_id,
                    &protocol_name,
                    request.target_block,
                    request.known_blocks.local_tip,
                    request.known_blocks.latest_immutable_block,
                    request
                        .known_blocks
                        .additional_blocks
                        .iter()
                        .map(|id| format!("{id:?}"))
                        .collect(),
                )
            });

        #[cfg(feature = "testing-era-boundaries")]
        let hold =
            self.ongoing_requests
                .config
                .testing_era_boundaries
                .as_ref()
                .and_then(|settings| settings.queued_request_hold.as_ref())
                .filter(|hold| {
                    hold.arm_file.as_ref().is_none_or(|path| path.exists())
                        && evidence.as_ref().is_some_and(|request| {
                            hold.provider_peer_id == request.peer_id.to_string()
                                && hold.protocol == request.protocol
                                && hold.requester_tip_not_equal_to.as_ref().is_none_or(|tip| {
                                    tip != &format!("{:?}", request.requester_tip)
                                })
                        })
                })
                .map(|hold| {
                    let selected = !hold.claimed.swap(true, Ordering::AcqRel);
                    (hold.release_file.clone(), selected)
                });
        #[cfg(feature = "testing-era-boundaries")]
        let queued_evidence = evidence.clone();
        #[cfg(feature = "testing-era-boundaries")]
        let hold_for_queue = hold.clone();
        #[cfg(feature = "testing-era-boundaries")]
        let evidence_for_queue = evidence.as_ref().map(RequestEvidence::observation);
        let future = Downloader::send_blocks_request(
            peer_id,
            control,
            request,
            protocol_name,
            reply_sender,
            #[cfg(feature = "testing-era-boundaries")]
            evidence,
        );
        #[cfg(feature = "testing-era-boundaries")]
        let future = async move {
            if let Some((release_file, true)) = hold {
                while !release_file.exists() {
                    sleep(Duration::from_millis(50)).await;
                }
                let request = queued_evidence
                    .as_ref()
                    .expect("configured hold has evidence")
                    .observation();
                observation::emit(Observation::QueuedRequestReleased {
                    request: request.clone(),
                });
                observation::emit(Observation::QueuedRequestFirstPolled { request });
            }
            future.await
        }
        .boxed();
        #[cfg(not(feature = "testing-era-boundaries"))]
        let future = future.boxed();
        self.ongoing_requests.sending_blocks_requests.push(future);
        #[cfg(feature = "testing-era-boundaries")]
        if let Some((_, selected)) = hold_for_queue {
            observation::emit(Observation::QueuedRequestCandidate {
                request: evidence_for_queue.expect("configured hold has evidence"),
                selected,
            });
        }

        self.ongoing_requests.try_notify_waker();
    }

    /// Polls the requests and responses under way, then the streams opened
    /// over the protocol.
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<ToSwarmEvent> {
        if let Poll::Ready(event) = self.ongoing_requests.poll(cx) {
            return Poll::Ready(event);
        }

        if let Poll::Ready(Some((peer_id, stream))) = self.incoming_streams.poll_next_unpin(cx) {
            self.ongoing_requests
                .handle_incoming_stream(peer_id, stream);
        }

        Poll::Pending
    }
}

impl OngoingRequests {
    fn new(
        config: Config,
        max_blocks_response_size: usize,
        #[cfg(feature = "testing-era-boundaries")] protocol_name: StreamProtocol,
        #[cfg(feature = "testing-era-boundaries")] local_peer_id: PeerId,
        #[cfg(feature = "testing-era-boundaries")] testing_hold_protocol: Option<StreamProtocol>,
        #[cfg(feature = "testing-era-boundaries")] testing_hold_claimed: Arc<AtomicBool>,
    ) -> Self {
        Self {
            receiving_blocks_responses: FuturesUnordered::new(),
            sending_blocks_responses: FuturesUnordered::new(),
            receiving_requests: FuturesUnordered::new(),
            incoming_streams_to_close: FuturesUnordered::new(),
            sending_blocks_requests: FuturesUnordered::new(),
            sending_tip_requests: FuturesUnordered::new(),
            receiving_tip_responses: FuturesUnordered::new(),
            sending_tip_responses: FuturesUnordered::new(),
            waker: None,
            config,
            max_blocks_response_size,
            #[cfg(feature = "testing-era-boundaries")]
            protocol_name,
            #[cfg(feature = "testing-era-boundaries")]
            local_peer_id,
            #[cfg(feature = "testing-era-boundaries")]
            testing_hold_protocol,
            #[cfg(feature = "testing-era-boundaries")]
            testing_hold_claimed,
        }
    }

    fn handle_tip_request(&self, peer_id: PeerId, stream: Libp2pStream) -> Poll<ToSwarmEvent> {
        let (reply_sender, reply_receiver) = mpsc::channel(1);

        self.sending_tip_responses.push(
            async move { Provider::provide_tip(reply_receiver, peer_id, stream).await }.boxed(),
        );

        Poll::Ready(ToSwarm::GenerateEvent(Event::TipRequest { reply_sender }))
    }

    #[cfg_attr(
        feature = "testing-era-boundaries",
        expect(
            clippy::too_many_lines,
            reason = "Keep feature-gated request observation and hold setup adjacent to provider dispatch."
        )
    )]
    fn handle_blocks_request(
        &self,
        peer_id: PeerId,
        request: BlocksRequest,
        stream: Libp2pStream,
    ) -> Poll<ToSwarmEvent> {
        let (reply_sender, reply_receiver) = mpsc::channel(1);
        let max_response_size = self.max_blocks_response_size;
        #[cfg(feature = "testing-era-boundaries")]
        let evidence = self.config.testing_era_boundaries.as_ref().map(|_| {
            RequestEvidence::new(
                peer_id,
                &self.protocol_name,
                request.target_block,
                request.known_blocks.local_tip,
                request.known_blocks.latest_immutable_block,
                request
                    .known_blocks
                    .additional_blocks
                    .iter()
                    .map(|id| format!("{id:?}"))
                    .collect(),
            )
        });
        #[cfg(feature = "testing-era-boundaries")]
        if let Some(evidence) = &evidence {
            if observation::node_journal_is_active() {
                observation::emit(Observation::ProviderRequestAccepted {
                    request: evidence.observation(),
                });
            }
            tracing::info!(
                target: LOG_TARGET,
                era_transition_event = "provider_request_accepted",
                timestamp_unix_ms = timestamp_unix_ms(),
                    timestamp_unix_ns = timestamp_unix_ns(),
                request_id = evidence.request_id,
                request_key = %evidence.request_key,
                peer_id = %evidence.peer_id,
                protocol = %evidence.protocol,
                target_block = ?evidence.target_block,
                requester_tip = ?evidence.requester_tip,
                latest_immutable_block = ?evidence.latest_immutable_block,
                "era-boundary experiment observed an accepted block request"
            );
        }
        #[cfg(feature = "testing-era-boundaries")]
        let hold_after_blocks = self
            .config
            .testing_era_boundaries
            .as_ref()
            .and_then(|settings| settings.hold_provider_after_blocks)
            .filter(|_| self.testing_hold_protocol.as_ref() == Some(&self.protocol_name))
            .map(std::num::NonZeroUsize::get);
        #[cfg(feature = "testing-era-boundaries")]
        let response_hold = EraBoundaryResponseHold {
            evidence,
            provider_peer_id: self.local_peer_id,
            after_blocks: hold_after_blocks,
            selected_peer_id: self
                .config
                .testing_era_boundaries
                .as_ref()
                .and_then(|settings| settings.hold_provider_for_peer_id.clone()),
            selected_protocol: self
                .config
                .testing_era_boundaries
                .as_ref()
                .and_then(|settings| settings.hold_provider_for_protocol.clone())
                .or_else(|| self.testing_hold_protocol.as_ref().map(ToString::to_string)),
            requester_tip_not_equal_to: self.config.testing_era_boundaries.as_ref().and_then(
                |settings| {
                    settings
                        .hold_provider_for_requester_tip_not_equal_to
                        .clone()
                },
            ),
            selected_provider_peer_id: self
                .config
                .testing_era_boundaries
                .as_ref()
                .and_then(|settings| settings.hold_provider_for_provider_peer_id.clone()),
            selected_target: self
                .config
                .testing_era_boundaries
                .as_ref()
                .and_then(|settings| settings.hold_provider_for_target.clone()),
            selected_requester_tip: self
                .config
                .testing_era_boundaries
                .as_ref()
                .and_then(|settings| settings.hold_provider_for_requester_tip.clone()),
            selected_latest_immutable: self
                .config
                .testing_era_boundaries
                .as_ref()
                .and_then(|settings| settings.hold_provider_for_latest_immutable.clone()),
            selected_additional_blocks: self
                .config
                .testing_era_boundaries
                .as_ref()
                .and_then(|settings| settings.hold_provider_for_additional_blocks.clone()),
            claimed: Arc::clone(&self.testing_hold_claimed),
        };

        self.sending_blocks_responses.push(
            Provider::provide_blocks(
                reply_receiver,
                peer_id,
                stream,
                max_response_size,
                self.config.peer_response_timeout,
                self.config.inbound_download_stream_timeout,
                #[cfg(feature = "testing-era-boundaries")]
                response_hold,
            )
            .boxed(),
        );

        Poll::Ready(ToSwarm::GenerateEvent(Event::BlocksRequest {
            target_block: request.target_block,
            requester_tip: request.known_blocks.local_tip,
            latest_immutable_block: request.known_blocks.latest_immutable_block,
            additional_blocks: request.known_blocks.additional_blocks,
            reply_sender,
        }))
    }

    fn handle_incoming_stream(&self, peer_id: PeerId, stream: Libp2pStream) {
        // Only requests still being read are limited here. Once the request
        // type is known, `admit_request` applies the per-type limits.
        if self.receiving_requests.len() >= self.config.max_inbound_requests.get() {
            self.reject_incoming_stream(stream, "too many pending incoming requests");
        } else {
            self.receiving_requests.push(
                Provider::receive_request(peer_id, stream, self.config.peer_response_timeout)
                    .boxed(),
            );
        }

        self.try_notify_waker();
    }

    /// Called once our tip request has been written to the peer. Starts
    /// receiving the tip response, which is delivered to the caller of
    /// `request_tip`.
    fn on_tip_request_sent(&self, tip_response_reader: TipResponseReader) {
        self.receiving_tip_responses.push(
            Downloader::receive_tip_response(
                tip_response_reader,
                self.config.peer_response_timeout,
            )
            .boxed(),
        );

        self.try_notify_waker();
    }

    /// Called once our blocks request has been written to the peer. Hands the
    /// caller of `request_blocks` a stream that receives the blocks response.
    fn on_blocks_request_sent(&self, blocks_response_reader: BlocksResponseReader) {
        self.receiving_blocks_responses.push(
            ready(Downloader::receive_blocks_response(
                blocks_response_reader,
                self.config.peer_response_timeout,
                self.max_blocks_response_size,
            ))
            .boxed(),
        );

        self.try_notify_waker();
    }

    /// Called once a peer's request has been received from its stream. Starts
    /// serving it and returns the event that asks the service for the
    /// response.
    fn on_request_received(&self, received_request: ReceivedRequest) -> Poll<ToSwarmEvent> {
        let ReceivedRequest {
            peer_id,
            stream,
            request,
        } = received_request;

        if let Err(reason) = self.admit_request(&request) {
            self.reject_incoming_stream(stream, reason);
            return Poll::Pending;
        }

        let event = match request {
            RequestMessage::Blocks(request) => self.handle_blocks_request(peer_id, request, stream),
            RequestMessage::Tip => self.handle_tip_request(peer_id, stream),
        };

        self.try_notify_waker();

        event
    }

    /// Decides whether a fully read inbound request should be served.
    fn admit_request(&self, request: &RequestMessage) -> Result<(), &'static str> {
        match request {
            RequestMessage::Blocks(_) => {
                if self.sending_blocks_responses.len() >= self.config.max_inbound_requests.get() {
                    return Err("too many concurrent download requests");
                }
                Ok(())
            }
            // Tip requests are cheap to serve, so they are never rejected.
            RequestMessage::Tip => Ok(()),
        }
    }

    fn reject_incoming_stream(&self, mut stream: Libp2pStream, reason: &str) {
        error!(target: LOG_TARGET, "Rejected incoming request: {reason}");

        self.incoming_streams_to_close.push(
            async move {
                drop(stream.close().await);
            }
            .boxed(),
        );

        self.try_notify_waker();
    }

    fn try_notify_waker(&self) {
        if let Some(waker) = &self.waker {
            waker.wake_by_ref();
        }
    }

    #[expect(
        clippy::cognitive_complexity,
        reason = "TODO: address this in a dedicated refactor"
    )]
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<ToSwarmEvent> {
        self.waker = Some(cx.waker().clone());

        if self.incoming_streams_to_close.poll_next_unpin(cx) == Poll::Ready(Some(())) {
            debug!(target: LOG_TARGET, "Incoming stream closed");
        }

        if let Poll::Ready(Some(result)) = self.sending_blocks_requests.poll_next_unpin(cx) {
            match result {
                Ok(blocks_response_reader) => {
                    self.on_blocks_request_sent(blocks_response_reader);
                }
                Err(err) => {
                    error!(target: LOG_TARGET, %err, "failed to send a block download request");
                }
            }

            return Poll::Pending;
        }

        if let Poll::Ready(Some(result)) = self.sending_tip_requests.poll_next_unpin(cx) {
            match result {
                Ok(tip_response_reader) => {
                    self.on_tip_request_sent(tip_response_reader);
                }
                Err(err) => {
                    error!(target: LOG_TARGET, %err, "failed to send a tip request");
                }
            }

            return Poll::Pending;
        }

        if let Poll::Ready(Some(_)) = self.receiving_blocks_responses.poll_next_unpin(cx) {
            return Poll::Pending;
        }

        if let Poll::Ready(Some(_)) = self.receiving_tip_responses.poll_next_unpin(cx) {
            return Poll::Pending;
        }

        if let Poll::Ready(Some(result)) = self.sending_blocks_responses.poll_next_unpin(cx) {
            if let Err(e) = result {
                error!(target: LOG_TARGET, "Sending response failed: {}", e);
            }

            self.try_notify_waker();

            return Poll::Pending;
        }

        if let Poll::Ready(Some(result)) = self.sending_tip_responses.poll_next_unpin(cx) {
            if let Err(e) = result {
                error!(target: LOG_TARGET, "Sending response failed: {}", e);
            }

            self.try_notify_waker();
            return Poll::Pending;
        }

        if let Poll::Ready(Some(result)) = self.receiving_requests.poll_next_unpin(cx) {
            match result {
                Ok(received_request) => return self.on_request_received(received_request),
                Err(e) => {
                    error!(target: LOG_TARGET, "Error while processing incoming request: {}", e);
                }
            }
        }

        Poll::Pending
    }
}

impl NetworkBehaviour for Behaviour {
    type ConnectionHandler = <StreamBehaviour as NetworkBehaviour>::ConnectionHandler;
    type ToSwarm = Event;

    fn handle_pending_inbound_connection(
        &mut self,
        connection_id: ConnectionId,
        local_addr: &Multiaddr,
        remote_addr: &Multiaddr,
    ) -> Result<(), ConnectionDenied> {
        self.stream_behaviour.handle_pending_inbound_connection(
            connection_id,
            local_addr,
            remote_addr,
        )
    }

    fn handle_established_inbound_connection(
        &mut self,
        connection_id: ConnectionId,
        peer_id: PeerId,
        local_addr: &Multiaddr,
        remote_addr: &Multiaddr,
    ) -> Result<Self::ConnectionHandler, ConnectionDenied> {
        self.stream_behaviour.handle_established_inbound_connection(
            connection_id,
            peer_id,
            local_addr,
            remote_addr,
        )
    }

    fn handle_pending_outbound_connection(
        &mut self,
        connection_id: ConnectionId,
        maybe_peer: Option<PeerId>,
        addresses: &[Multiaddr],
        effective_role: Endpoint,
    ) -> Result<Vec<Multiaddr>, ConnectionDenied> {
        self.stream_behaviour.handle_pending_outbound_connection(
            connection_id,
            maybe_peer,
            addresses,
            effective_role,
        )
    }

    fn handle_established_outbound_connection(
        &mut self,
        connection_id: ConnectionId,
        peer_id: PeerId,
        addr: &Multiaddr,
        role_override: Endpoint,
        port: PortUse,
    ) -> Result<Self::ConnectionHandler, ConnectionDenied> {
        self.stream_behaviour
            .handle_established_outbound_connection(
                connection_id,
                peer_id,
                addr,
                role_override,
                port,
            )
    }

    fn on_swarm_event(&mut self, event: FromSwarm) {
        self.stream_behaviour.on_swarm_event(event);
    }

    fn on_connection_handler_event(
        &mut self,
        _: PeerId,
        _: ConnectionId,
        event: <Self::ConnectionHandler as ConnectionHandler>::ToBehaviour,
    ) {
        // The stream handler never reports events to its behaviour.
        match event {}
    }

    fn poll(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<ToSwarm<Self::ToSwarm, THandlerInEvent<Self>>> {
        if let Poll::Ready(event) = self.sync_protocol_state.poll(cx) {
            return Poll::Ready(event);
        }

        if let Some(old_era) = &mut self.old_era
            && let Poll::Ready(event) = old_era.poll(cx)
        {
            return Poll::Ready(event);
        }

        if let Poll::Ready(ToSwarm::Dial { opts }) = self.stream_behaviour.poll(cx) {
            // If we dial, some outgoing task is created, poll again.
            cx.waker().wake_by_ref();
            return Poll::Ready(ToSwarm::Dial { opts });
        }

        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use std::{iter, time::Duration};
    #[cfg(feature = "testing-era-boundaries")]
    use std::{
        fs,
        sync::{Arc, atomic::Ordering},
    };

    use futures::StreamExt as _;
    use lb_core::{
        block::{Block, BlockLimits},
        header::HeaderId,
    };
    use lb_cryptarchia_engine::Slot;
    use libp2p::{Multiaddr, PeerId, StreamProtocol, Swarm, bytes::Bytes, swarm::SwarmEvent};
    use libp2p_swarm_test::SwarmExt as _;
    use rand::{Rng as _, thread_rng};
    #[cfg(feature = "testing-era-boundaries")]
    use tempfile::tempdir;
    use tokio::{
        sync::{mpsc, oneshot},
        time::timeout,
    };

    #[cfg(feature = "testing-era-boundaries")]
    use crate::config::{EraBoundaryTestingConfig, QueuedRequestHold};
    use crate::{
        AdditionalBlocks, BlocksProviderResponse, BlocksUnavailableReason, DynError,
        ProviderResponse, TipProviderResponse,
        TipResponse::Tip,
        TipResponseFailureReason,
        config::Config,
        libp2p::{
            behaviour::{Behaviour, BoxedStream, Event},
            errors::{ChainSyncError, ChainSyncErrorKind},
        },
        messages::{SerialisedBlock, TipResponse},
    };

    #[cfg(feature = "testing-era-boundaries")]
    #[tokio::test]
    async fn queued_request_hold_selects_peer_protocol_and_armed_tip_once() {
        let directory = tempdir().unwrap();
        let arm_file = directory.path().join("arm");
        let provider = PeerId::random();
        let hold = QueuedRequestHold {
            provider_peer_id: provider.to_string(),
            protocol: "/tests/chain-sync".to_owned(),
            release_file: directory.path().join("release"),
            arm_file: Some(arm_file.clone()),
            requester_tip_not_equal_to: Some(format!("{:?}", HeaderId::from([2; 32]))),
            claimed: Arc::default(),
        };
        let config = Config {
            peer_response_timeout: Duration::from_secs(1),
            max_inbound_requests: 4.try_into().unwrap(),
            inbound_download_stream_timeout: Duration::from_secs(120),
            testing_era_boundaries: Some(EraBoundaryTestingConfig {
                queued_request_hold: Some(hold.clone()),
                ..Default::default()
            }),
        };
        let mut requester = new_swarm_with_quic(config);
        let request = |requester: &mut Swarm<Behaviour>, peer, tip| {
            request_blocks(
                requester,
                1,
                HeaderId::from([1; 32]),
                tip,
                HeaderId::from([3; 32]),
                &AdditionalBlocks::empty(),
                peer,
            )
        };
        let _unarmed = request(&mut requester, provider, HeaderId::from([4; 32]));
        assert!(!hold.claimed.load(Ordering::Acquire));
        fs::write(arm_file, b"arm").unwrap();
        let _wrong_peer = request(&mut requester, PeerId::random(), HeaderId::from([4; 32]));
        let _excluded_tip = request(&mut requester, provider, HeaderId::from([2; 32]));
        requester.behaviour_mut().sync_protocol_state.protocol_name =
            StreamProtocol::new("/tests/other");
        let _wrong_protocol = request(&mut requester, provider, HeaderId::from([4; 32]));
        requester.behaviour_mut().sync_protocol_state.protocol_name =
            StreamProtocol::new("/tests/chain-sync");
        assert!(!hold.claimed.load(Ordering::Acquire));
        let _selected = request(&mut requester, provider, HeaderId::from([4; 32]));
        assert!(hold.claimed.load(Ordering::Acquire));
        let _duplicate = request(&mut requester, provider, HeaderId::from([4; 32]));
        assert!(hold.claimed.load(Ordering::Acquire));
    }

    #[cfg(feature = "testing-era-boundaries")]
    #[tokio::test]
    async fn selected_queued_request_waits_for_release_across_rotation() {
        let config = Config {
            peer_response_timeout: Duration::from_secs(1),
            max_inbound_requests: 4.try_into().unwrap(),
            inbound_download_stream_timeout: Duration::from_secs(120),
            testing_era_boundaries: None,
        };
        let (mut provider, provider_peer, mut requester) =
            connect_provider_and_downloader(config).await;
        let directory = tempdir().unwrap();
        let release_file = directory.path().join("release");
        let f0 = requester
            .behaviour()
            .sync_protocol_state
            .protocol_name
            .clone();
        let hold = QueuedRequestHold {
            provider_peer_id: provider_peer.to_string(),
            protocol: f0.to_string(),
            release_file: release_file.clone(),
            arm_file: None,
            requester_tip_not_equal_to: None,
            claimed: Arc::default(),
        };
        requester
            .behaviour_mut()
            .sync_protocol_state
            .ongoing_requests
            .config
            .testing_era_boundaries = Some(EraBoundaryTestingConfig {
            queued_request_hold: Some(hold.clone()),
            ..Default::default()
        });
        let mut replies = request_blocks(
            &mut requester,
            1,
            HeaderId::from([1; 32]),
            HeaderId::from([2; 32]),
            HeaderId::from([3; 32]),
            &AdditionalBlocks::empty(),
            provider_peer,
        );
        assert!(hold.claimed.load(Ordering::Acquire));
        let reply = replies.pop().unwrap();
        let mut reply = Box::pin(reply);
        assert!(
            timeout(Duration::from_millis(100), async {
                loop {
                    tokio::select! {
                        result = &mut reply => return result,
                        _ = requester.next() => {},
                        _ = provider.next() => {},
                    }
                }
            })
            .await
            .is_err()
        );
        let f1 = StreamProtocol::new("/tests/chain-sync-f1");
        requester.behaviour_mut().start_new_era(f1.clone());
        provider.behaviour_mut().start_new_era(f1);
        fs::write(release_file, b"release").unwrap();
        tokio::spawn(async move { requester.loop_on_next().await });
        tokio::spawn(run_provider(provider, StandardProvider { blocks_count: 1 }));
        assert!(
            timeout(Duration::from_secs(10), reply)
                .await
                .unwrap()
                .is_err()
        );
    }

    #[tokio::test]
    async fn queued_old_era_request_loses_reply_after_both_swarms_rotate() {
        let config = Config {
            peer_response_timeout: Duration::from_secs(1),
            max_inbound_requests: 4.try_into().unwrap(),
            inbound_download_stream_timeout: Duration::from_secs(120),
            #[cfg(feature = "testing-era-boundaries")]
            testing_era_boundaries: None,
        };
        let (mut provider, provider_peer, mut requester) =
            connect_provider_and_downloader(config).await;
        let f0 = requester
            .behaviour()
            .sync_protocol_state
            .protocol_name
            .clone();
        let mut replies = request_blocks(
            &mut requester,
            1,
            HeaderId::from([1; 32]),
            HeaderId::from([2; 32]),
            HeaderId::from([3; 32]),
            &AdditionalBlocks::empty(),
            provider_peer,
        );
        assert_eq!(
            requester
                .behaviour()
                .sync_protocol_state
                .ongoing_requests
                .sending_blocks_requests
                .len(),
            1
        );

        let f1 = StreamProtocol::new("/tests/chain-sync-f1");
        requester.behaviour_mut().start_new_era(f1.clone());
        provider.behaviour_mut().start_new_era(f1);
        assert!(requester.behaviour().old_era.is_some());
        assert_ne!(requester.behaviour().sync_protocol_state.protocol_name, f0);

        tokio::spawn(async move { requester.loop_on_next().await });
        tokio::spawn(run_provider(provider, StandardProvider { blocks_count: 1 }));
        let reply = replies.pop().unwrap();
        assert!(
            timeout(Duration::from_secs(10), reply)
                .await
                .unwrap()
                .is_err()
        );
    }

    #[tokio::test]
    async fn test_block_sync_between_two_swarms() {
        let config = Config {
            peer_response_timeout: Duration::from_secs(1),
            max_inbound_requests: 4.try_into().unwrap(),
            inbound_download_stream_timeout: Duration::from_secs(120),
            #[cfg(feature = "testing-era-boundaries")]
            testing_era_boundaries: None,
        };
        let (mut downloader_swarm, provider_peer_id) =
            start_provider_and_downloader(200, config).await;

        let reply_receivers = request_blocks(
            &mut downloader_swarm,
            1,
            HeaderId::from([0; 32]),
            HeaderId::from([0; 32]),
            HeaderId::from([0; 32]),
            &AdditionalBlocks::empty(),
            provider_peer_id,
        );

        tokio::spawn(async move { downloader_swarm.loop_on_next().await });

        let (blocks, errors) = wait_block_messages(reply_receivers).await;

        assert_eq!(blocks.len(), 200);
        assert_eq!(errors.len(), 0);
    }

    #[tokio::test]
    async fn test_reject_excess_blocks_requests() {
        let config = Config {
            peer_response_timeout: Duration::from_secs(1),
            max_inbound_requests: 4.try_into().unwrap(),
            inbound_download_stream_timeout: Duration::from_secs(120),
            #[cfg(feature = "testing-era-boundaries")]
            testing_era_boundaries: None,
        };
        let (mut downloader_swarm, provider_peer_id) =
            start_provider_and_downloader(1, config.clone()).await;

        let reply_receivers = request_blocks(
            &mut downloader_swarm,
            config.max_inbound_requests.get() + 1,
            HeaderId::from([0; 32]),
            HeaderId::from([0; 32]),
            HeaderId::from([0; 32]),
            &AdditionalBlocks::empty(),
            provider_peer_id,
        );

        tokio::spawn(async move { downloader_swarm.loop_on_next().await });

        let (blocks, errors) = wait_block_messages(reply_receivers).await;

        assert_eq!(blocks.len(), config.max_inbound_requests.get());
        assert_eq!(errors.len(), 1);
    }

    #[tokio::test]
    async fn test_tip_request() {
        let config = Config {
            peer_response_timeout: Duration::from_secs(1),
            max_inbound_requests: 4.try_into().unwrap(),
            inbound_download_stream_timeout: Duration::from_secs(120),
            #[cfg(feature = "testing-era-boundaries")]
            testing_era_boundaries: None,
        };
        let (mut downloader_swarm, provider_peer_id) =
            start_provider_and_downloader(0, config).await;

        let reply_receiver = request_tip(&mut downloader_swarm, provider_peer_id);

        tokio::spawn(async move { downloader_swarm.loop_on_next().await });

        let Tip { tip, slot, height } = reply_receiver.await.unwrap().unwrap() else {
            panic!("Expected a tip response");
        };

        assert_eq!(tip, HeaderId::from([0; 32]));
        assert_eq!(slot, Slot::from(0));
        assert_eq!(height, 0);
    }

    #[tokio::test]
    async fn test_get_tip_while_download_requests_are_full() {
        let config = Config {
            peer_response_timeout: Duration::from_secs(5),
            max_inbound_requests: 4.try_into().unwrap(),
            inbound_download_stream_timeout: Duration::from_secs(120),
            #[cfg(feature = "testing-era-boundaries")]
            testing_era_boundaries: None,
        };
        let (provider_swarm, provider_peer_id, provider_addr) =
            setup_provider_swarm(config.clone());

        // Never answer download requests so they keep occupying all slots, but
        // report each one as it arrives.
        let (download_tx, mut download_rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut provider_swarm = provider_swarm;
            #[expect(
                clippy::collection_is_never_read,
                reason = "Holding the reply senders keeps the download requests pending."
            )]
            let mut pending_downloads = Vec::new();
            while let Some(event) = provider_swarm.next().await {
                match event {
                    SwarmEvent::Behaviour(Event::TipRequest { reply_sender }) => {
                        reply_sender
                            .send(StandardProvider { blocks_count: 0 }.handle_tip_request())
                            .await
                            .unwrap();
                    }
                    SwarmEvent::Behaviour(Event::BlocksRequest { reply_sender, .. }) => {
                        pending_downloads.push(reply_sender);
                        download_tx.send(()).unwrap();
                    }
                    _ => {}
                }
            }
        });

        let mut downloader_swarm =
            setup_downloader_and_connect(provider_addr, config.clone()).await;
        let streams = request_blocks(
            &mut downloader_swarm,
            config.max_inbound_requests.get(),
            HeaderId::from([0; 32]),
            HeaderId::from([0; 32]),
            HeaderId::from([0; 32]),
            &AdditionalBlocks::empty(),
            provider_peer_id,
        );
        let tip_receiver = request_tip(&mut downloader_swarm, provider_peer_id);
        let excess_streams = request_blocks(
            &mut downloader_swarm,
            1,
            HeaderId::from([0; 32]),
            HeaderId::from([0; 32]),
            HeaderId::from([0; 32]),
            &AdditionalBlocks::empty(),
            provider_peer_id,
        );

        tokio::spawn(async move { downloader_swarm.loop_on_next().await });

        timeout(Duration::from_secs(10), async move {
            // Exactly `max_inbound_requests` downloads reach the provider.
            for _ in 0..config.max_inbound_requests.get() {
                download_rx.recv().await.unwrap();
            }

            let Tip { tip, .. } = tip_receiver.await.unwrap().unwrap() else {
                panic!("Expected a tip response");
            };
            assert_eq!(tip, HeaderId::from([0; 32]));

            let (blocks, errors) = wait_block_messages(excess_streams).await;
            assert_eq!(blocks.len(), 0);
            assert_eq!(errors.len(), 1);
            assert!(download_rx.try_recv().is_err());
        })
        .await
        .expect("test timed out");

        drop(streams);
    }

    #[tokio::test]
    async fn test_timeout() {
        let config = Config {
            peer_response_timeout: Duration::from_secs(1),
            max_inbound_requests: 4.try_into().unwrap(),
            inbound_download_stream_timeout: Duration::from_secs(120),
            #[cfg(feature = "testing-era-boundaries")]
            testing_era_boundaries: None,
        };
        let mut provider_swarm = new_swarm_with_quic(config.clone());
        let provider_swarm_peer_id = *provider_swarm.local_peer_id();

        let provider_addr: Multiaddr = format!(
            "/ip4/127.0.0.1/udp/{}/quic-v1",
            thread_rng().gen_range(10000..60000)
        )
        .parse()
        .unwrap();

        provider_swarm.listen_on(provider_addr.clone()).unwrap();

        tokio::spawn(async move {
            while let Some(event) = provider_swarm.next().await {
                if let SwarmEvent::Behaviour(Event::BlocksRequest { .. }) = event {
                    tokio::time::sleep(Duration::from_secs(100)).await;
                }
            }
        });

        let mut downloader_swarm = new_swarm_with_quic(config);
        downloader_swarm.dial_and_wait(provider_addr).await;

        let reply_receivers = request_blocks(
            &mut downloader_swarm,
            1,
            HeaderId::from([0; 32]),
            HeaderId::from([0; 32]),
            HeaderId::from([0; 32]),
            &AdditionalBlocks::empty(),
            provider_swarm_peer_id,
        );

        tokio::spawn(async move { downloader_swarm.loop_on_next().await });

        let (_blocks, errors) = wait_block_messages(reply_receivers).await;

        assert!(matches!(errors[0].kind, ChainSyncErrorKind::Timeout(_)));
    }

    #[tokio::test]
    async fn test_tip_request_rejection() {
        let config = Config {
            peer_response_timeout: Duration::from_secs(1),
            max_inbound_requests: 4.try_into().unwrap(),
            inbound_download_stream_timeout: Duration::from_secs(120),
            #[cfg(feature = "testing-era-boundaries")]
            testing_era_boundaries: None,
        };
        let (mut downloader_swarm, provider_peer_id) = start_rejecting_provider(config).await;

        let reply_receiver = request_tip(&mut downloader_swarm, provider_peer_id);

        tokio::spawn(async move { downloader_swarm.loop_on_next().await });

        let result = reply_receiver.await.unwrap();
        let err = result.unwrap_err();
        assert!(matches!(err.kind, ChainSyncErrorKind::RequestTipError(_)));
    }

    #[tokio::test]
    async fn test_block_request_rejection() {
        let config = Config {
            peer_response_timeout: Duration::from_secs(1),
            max_inbound_requests: 4.try_into().unwrap(),
            inbound_download_stream_timeout: Duration::from_secs(120),
            #[cfg(feature = "testing-era-boundaries")]
            testing_era_boundaries: None,
        };
        let (mut downloader_swarm, provider_peer_id) = start_rejecting_provider(config).await;

        let reply_receivers = request_blocks(
            &mut downloader_swarm,
            1,
            HeaderId::from([0; 32]),
            HeaderId::from([0; 32]),
            HeaderId::from([0; 32]),
            &AdditionalBlocks::empty(),
            provider_peer_id,
        );

        tokio::spawn(async move { downloader_swarm.loop_on_next().await });

        let (blocks, errors) = wait_block_messages(reply_receivers).await;

        assert_eq!(blocks.len(), 0);
        assert_eq!(errors.len(), 1);
    }

    #[tokio::test]
    async fn test_block_stream_error_during_transmission() {
        let config = Config {
            peer_response_timeout: Duration::from_secs(1),
            max_inbound_requests: 4.try_into().unwrap(),
            inbound_download_stream_timeout: Duration::from_secs(120),
            #[cfg(feature = "testing-era-boundaries")]
            testing_era_boundaries: None,
        };
        let (mut downloader_swarm, provider_peer_id) =
            start_provider_with_stream_error(config).await;

        let reply_receivers = request_blocks(
            &mut downloader_swarm,
            1,
            HeaderId::from([0; 32]),
            HeaderId::from([0; 32]),
            HeaderId::from([0; 32]),
            &AdditionalBlocks::empty(),
            provider_peer_id,
        );

        tokio::spawn(async move { downloader_swarm.loop_on_next().await });

        let (blocks, errors) = wait_block_messages(reply_receivers).await;

        assert_eq!(blocks.len(), 1);
        assert_eq!(errors.len(), 1);
    }

    #[tokio::test]
    async fn test_new_era_over_open_connection() {
        let config = Config {
            peer_response_timeout: Duration::from_secs(1),
            max_inbound_requests: 4.try_into().unwrap(),
            inbound_download_stream_timeout: Duration::from_secs(120),
            #[cfg(feature = "testing-era-boundaries")]
            testing_era_boundaries: None,
        };
        let (mut provider_swarm, provider_peer_id, mut downloader_swarm) =
            connect_provider_and_downloader(config).await;

        // Both peers start a new era, with a new protocol, after they
        // connected.
        let next_protocol = StreamProtocol::new("/tests/chain-sync/next");
        provider_swarm
            .behaviour_mut()
            .start_new_era(next_protocol.clone());
        downloader_swarm
            .behaviour_mut()
            .start_new_era(next_protocol);

        tokio::spawn(run_provider(
            provider_swarm,
            StandardProvider { blocks_count: 10 },
        ));

        let reply_receivers = request_blocks(
            &mut downloader_swarm,
            1,
            HeaderId::from([0; 32]),
            HeaderId::from([0; 32]),
            HeaderId::from([0; 32]),
            &AdditionalBlocks::empty(),
            provider_peer_id,
        );

        tokio::spawn(async move { downloader_swarm.loop_on_next().await });

        let (blocks, errors) = timeout(
            Duration::from_secs(10),
            wait_block_messages(reply_receivers),
        )
        .await
        .expect("The download should go over the open connection");

        assert_eq!(blocks.len(), 10);
        assert_eq!(errors.len(), 0);
    }

    #[tokio::test]
    async fn test_old_era_request_under_way_is_served_during_the_transition() {
        let config = Config {
            peer_response_timeout: Duration::from_secs(1),
            max_inbound_requests: 4.try_into().unwrap(),
            inbound_download_stream_timeout: Duration::from_secs(120),
            #[cfg(feature = "testing-era-boundaries")]
            testing_era_boundaries: None,
        };
        let (mut provider_swarm, provider_peer_id, mut downloader_swarm) =
            connect_provider_and_downloader(config).await;

        // The provider starts a new era once the request has reached it, and
        // only then answers it.
        tokio::spawn(async move {
            while let Some(event) = provider_swarm.next().await {
                if let SwarmEvent::Behaviour(Event::BlocksRequest { reply_sender, .. }) = event {
                    provider_swarm
                        .behaviour_mut()
                        .start_new_era(StreamProtocol::new("/tests/chain-sync/next"));
                    let response = StandardProvider { blocks_count: 10 }.handle_blocks_request(0);
                    tokio::spawn(async move {
                        reply_sender.send(response).await.unwrap();
                    });
                }
            }
        });

        let reply_receivers = request_blocks(
            &mut downloader_swarm,
            1,
            HeaderId::from([0; 32]),
            HeaderId::from([0; 32]),
            HeaderId::from([0; 32]),
            &AdditionalBlocks::empty(),
            provider_peer_id,
        );

        tokio::spawn(async move { downloader_swarm.loop_on_next().await });

        let (blocks, errors) = timeout(
            Duration::from_secs(10),
            wait_block_messages(reply_receivers),
        )
        .await
        .expect("The request under way should be served");

        assert_eq!(blocks.len(), 10);
        assert_eq!(errors.len(), 0);
    }

    #[tokio::test]
    async fn test_old_era_protocol_is_refused_once_a_new_era_starts() {
        let config = Config {
            peer_response_timeout: Duration::from_secs(1),
            max_inbound_requests: 4.try_into().unwrap(),
            inbound_download_stream_timeout: Duration::from_secs(120),
            #[cfg(feature = "testing-era-boundaries")]
            testing_era_boundaries: None,
        };
        let (mut provider_swarm, provider_peer_id, mut downloader_swarm) =
            connect_provider_and_downloader(config).await;

        // Only the provider starts a new era: the downloader still speaks the
        // protocol of the era before.
        provider_swarm
            .behaviour_mut()
            .start_new_era(StreamProtocol::new("/tests/chain-sync/next"));

        tokio::spawn(run_provider(
            provider_swarm,
            StandardProvider { blocks_count: 10 },
        ));

        let reply_receivers = request_blocks(
            &mut downloader_swarm,
            1,
            HeaderId::from([0; 32]),
            HeaderId::from([0; 32]),
            HeaderId::from([0; 32]),
            &AdditionalBlocks::empty(),
            provider_peer_id,
        );

        tokio::spawn(async move { downloader_swarm.loop_on_next().await });

        let (blocks, errors) = wait_block_messages(reply_receivers).await;

        assert_eq!(blocks.len(), 0);
        assert_eq!(errors.len(), 1);
    }

    #[tokio::test]
    async fn test_stalled_download_frees_provider_slot() {
        // A single download slot, and enough block bytes that the provider
        // can't finish sending unless the downloader keeps reading.
        let config = Config {
            peer_response_timeout: Duration::from_secs(1),
            max_inbound_requests: 1.try_into().unwrap(),
            inbound_download_stream_timeout: Duration::from_secs(120),
            #[cfg(feature = "testing-era-boundaries")]
            testing_era_boundaries: None,
        };
        let blocks_count = 400;
        let (provider_swarm, provider_peer_id, provider_addr) =
            setup_provider_swarm(config.clone());
        tokio::spawn(run_provider(
            provider_swarm,
            LargeBlocksProvider {
                blocks_count,
                block_size: 64 * 1024,
            },
        ));
        let mut downloader_swarm = setup_downloader_and_connect(provider_addr, config).await;
        let request = |swarm: &mut Swarm<Behaviour>| {
            request_blocks(
                swarm,
                1,
                HeaderId::from([0; 32]),
                HeaderId::from([0; 32]),
                HeaderId::from([0; 32]),
                &AdditionalBlocks::empty(),
                provider_peer_id,
            )
        };

        // Start a download that is never consumed.
        let _stalled = request(&mut downloader_swarm);
        drop(
            timeout(Duration::from_secs(3), async {
                loop {
                    downloader_swarm.select_next_some().await;
                }
            })
            .await,
        );

        let streams = request(&mut downloader_swarm);
        tokio::spawn(async move { downloader_swarm.loop_on_next().await });

        let (blocks, errors) = wait_block_messages(streams).await;

        assert_eq!(blocks.len(), blocks_count);
        assert_eq!(errors.len(), 0);
    }

    #[tokio::test]
    async fn test_slow_consumer_frees_provider_slot() {
        // A single download slot, and more block bytes than the transport
        // buffers, so the provider only finishes early if the downloader reads
        // ahead of its consumer.
        let config = Config {
            peer_response_timeout: Duration::from_secs(1),
            max_inbound_requests: 1.try_into().unwrap(),
            inbound_download_stream_timeout: Duration::from_secs(120),
            #[cfg(feature = "testing-era-boundaries")]
            testing_era_boundaries: None,
        };
        let blocks_count = 400;
        let (provider_swarm, provider_peer_id, provider_addr) =
            setup_provider_swarm(config.clone());
        tokio::spawn(run_provider(
            provider_swarm,
            LargeBlocksProvider {
                blocks_count,
                block_size: 64 * 1024,
            },
        ));
        let request = |swarm: &mut Swarm<Behaviour>| {
            request_blocks(
                swarm,
                1,
                HeaderId::from([0; 32]),
                HeaderId::from([0; 32]),
                HeaderId::from([0; 32]),
                &AdditionalBlocks::empty(),
                provider_peer_id,
            )
        };

        // Consume a download slower than the provider sends it, but faster
        // than the provider's send timeout.
        let mut slow_swarm =
            setup_downloader_and_connect(provider_addr.clone(), config.clone()).await;
        let slow_streams = request(&mut slow_swarm);
        tokio::spawn(async move { slow_swarm.loop_on_next().await });
        let slow_download = tokio::spawn(async move {
            let mut stream = slow_streams.into_iter().next().unwrap().await.unwrap();
            let mut blocks = 0;
            while let Some(block) = stream.next().await {
                block.unwrap();
                blocks += 1;
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            blocks
        });

        // Well before the slow consumer is done, the slot is free again.
        tokio::time::sleep(Duration::from_secs(3)).await;
        let mut downloader_swarm = setup_downloader_and_connect(provider_addr, config).await;
        let streams = request(&mut downloader_swarm);
        tokio::spawn(async move { downloader_swarm.loop_on_next().await });

        let (blocks, errors) = wait_block_messages(streams).await;

        assert_eq!(blocks.len(), blocks_count);
        assert_eq!(errors.len(), 0);
        assert_eq!(slow_download.await.unwrap(), blocks_count);
    }

    /// If a download request reads each block within `peer_response_timeout`,
    /// but slowly enough to hold the stream, it is cut aff after
    /// `inbound_download_stream_timeout`, so the provider's slot can be
    /// freed to serve a next request.
    #[tokio::test]
    async fn test_inbound_download_stream_timeout_frees_provider_slot() {
        // The provider sends more block bytes than the downloader's read-ahead
        // and the transport buffers, so it can only send as fast as the
        // requester consumes.
        let config = Config {
            peer_response_timeout: Duration::from_secs(1),
            max_inbound_requests: 1.try_into().unwrap(),
            inbound_download_stream_timeout: Duration::from_secs(2),
            #[cfg(feature = "testing-era-boundaries")]
            testing_era_boundaries: None,
        };
        let (provider_swarm, provider_peer_id, provider_addr) =
            setup_provider_swarm(config.clone());
        tokio::spawn(run_provider(
            provider_swarm,
            LargeBlocksProvider {
                blocks_count: 60,
                block_size: BLOCK_LIMITS.max_transactions_size as usize,
            },
        ));
        let request = |swarm: &mut Swarm<Behaviour>| {
            request_blocks(
                swarm,
                1,
                HeaderId::from([0; 32]),
                HeaderId::from([0; 32]),
                HeaderId::from([0; 32]),
                &AdditionalBlocks::empty(),
                provider_peer_id,
            )
        };

        // Consume a download one block per 500ms (< `peer_response_timeout`).
        // The whole download would take ~30s (>
        // `inbound_download_stream_timeout`).
        let mut slow_swarm =
            setup_downloader_and_connect(provider_addr.clone(), config.clone()).await;
        let slow_streams = request(&mut slow_swarm);
        tokio::spawn(async move { slow_swarm.loop_on_next().await });
        tokio::spawn(async move {
            let mut stream = slow_streams.into_iter().next().unwrap().await.unwrap();
            while stream.next().await.is_some() {
                tokio::time::sleep(config.peer_response_timeout / 2).await;
            }
        });

        // After `inbound_download_stream_timeout`, the slot is free again.
        // So, a new download should succeed.
        tokio::time::sleep(config.inbound_download_stream_timeout + Duration::from_secs(1)).await;
        let mut downloader_swarm = setup_downloader_and_connect(provider_addr, config).await;
        let streams = request(&mut downloader_swarm);
        tokio::spawn(async move { downloader_swarm.loop_on_next().await });

        let mut stream = streams.into_iter().next().unwrap().await.unwrap();
        assert!(matches!(stream.next().await, Some(Ok(_))));
    }

    /// A provider and a downloader connected to each other, neither of them
    /// polled since.
    async fn connect_provider_and_downloader(
        config: Config,
    ) -> (Swarm<Behaviour>, PeerId, Swarm<Behaviour>) {
        let (mut provider_swarm, provider_peer_id, provider_addr) =
            setup_provider_swarm(config.clone());
        provider_swarm.add_external_address(provider_addr);

        let mut downloader_swarm = new_swarm_with_quic(config);
        downloader_swarm.connect(&mut provider_swarm).await;

        (provider_swarm, provider_peer_id, downloader_swarm)
    }

    async fn setup_downloader_and_connect(
        provider_addr: Multiaddr,
        config: Config,
    ) -> Swarm<Behaviour> {
        let mut downloader_swarm = new_swarm_with_quic(config);
        downloader_swarm.dial_and_wait(provider_addr).await;
        downloader_swarm
    }

    trait ProviderBehavior: Send + 'static {
        fn handle_tip_request(&self) -> TipProviderResponse;
        fn handle_blocks_request(&self, blocks_count: usize) -> BlocksProviderResponse;
    }

    struct StandardProvider {
        blocks_count: usize,
    }

    impl ProviderBehavior for StandardProvider {
        fn handle_tip_request(&self) -> TipProviderResponse {
            ProviderResponse::Available(Tip {
                tip: HeaderId::from([0; 32]),
                slot: Slot::from(0),
                height: 0,
            })
        }

        fn handle_blocks_request(&self, _requested: usize) -> BlocksProviderResponse {
            ProviderResponse::Available(
                futures::stream::iter(
                    iter::repeat_with(|| Bytes::from_static(&[0; 32]))
                        .take(self.blocks_count)
                        .map(Ok),
                )
                .boxed(),
            )
        }
    }

    struct LargeBlocksProvider {
        blocks_count: usize,
        block_size: usize,
    }

    impl ProviderBehavior for LargeBlocksProvider {
        fn handle_tip_request(&self) -> TipProviderResponse {
            ProviderResponse::Unavailable {
                reason: TipResponseFailureReason::NodeNotOnline,
            }
        }

        fn handle_blocks_request(&self, _requested: usize) -> BlocksProviderResponse {
            let block = Bytes::from(vec![0; self.block_size]);
            ProviderResponse::Available(
                futures::stream::iter(iter::repeat_n(block, self.blocks_count).map(Ok)).boxed(),
            )
        }
    }

    struct RejectingProvider;

    impl ProviderBehavior for RejectingProvider {
        fn handle_tip_request(&self) -> TipProviderResponse {
            ProviderResponse::Unavailable {
                reason: TipResponseFailureReason::NodeNotOnline,
            }
        }

        fn handle_blocks_request(&self, _requested: usize) -> BlocksProviderResponse {
            ProviderResponse::Unavailable {
                reason: BlocksUnavailableReason::Unknown,
            }
        }
    }

    struct ErrorStreamProvider {
        success_count: usize,
    }

    impl ProviderBehavior for ErrorStreamProvider {
        fn handle_tip_request(&self) -> TipProviderResponse {
            ProviderResponse::Available(Tip {
                tip: HeaderId::from([0; 32]),
                slot: Slot::from(0),
                height: 0,
            })
        }

        fn handle_blocks_request(&self, _requested: usize) -> BlocksProviderResponse {
            let success_count = self.success_count;
            ProviderResponse::Available(
                futures::stream::iter((0..50).map(move |i| {
                    if i < success_count {
                        Ok(Bytes::from_static(&[0; 32]))
                    } else {
                        Err(Box::new(std::io::Error::other("Simulated storage failure"))
                            as DynError)
                    }
                }))
                .boxed(),
            )
        }
    }

    async fn run_provider<B: ProviderBehavior>(mut provider_swarm: Swarm<Behaviour>, behavior: B) {
        while let Some(event) = provider_swarm.next().await {
            match event {
                SwarmEvent::Behaviour(Event::TipRequest { reply_sender }) => {
                    reply_sender
                        .send(behavior.handle_tip_request())
                        .await
                        .unwrap();
                }
                SwarmEvent::Behaviour(Event::BlocksRequest { reply_sender, .. }) => {
                    let response = behavior.handle_blocks_request(0);
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        reply_sender.send(response).await.unwrap();
                    });
                }
                _ => {}
            }
        }
    }

    async fn start_provider_and_downloader(
        blocks_count: usize,
        config: Config,
    ) -> (Swarm<Behaviour>, PeerId) {
        let (provider_swarm, provider_peer_id, provider_addr) =
            setup_provider_swarm(config.clone());

        tokio::spawn(run_provider(
            provider_swarm,
            StandardProvider { blocks_count },
        ));

        let downloader_swarm = setup_downloader_and_connect(provider_addr, config).await;
        (downloader_swarm, provider_peer_id)
    }

    async fn start_rejecting_provider(config: Config) -> (Swarm<Behaviour>, PeerId) {
        let (provider_swarm, provider_peer_id, provider_addr) =
            setup_provider_swarm(config.clone());

        tokio::spawn(run_provider(provider_swarm, RejectingProvider));

        let downloader_swarm = setup_downloader_and_connect(provider_addr, config).await;
        (downloader_swarm, provider_peer_id)
    }

    async fn start_provider_with_stream_error(config: Config) -> (Swarm<Behaviour>, PeerId) {
        let (provider_swarm, provider_peer_id, provider_addr) =
            setup_provider_swarm(config.clone());

        tokio::spawn(run_provider(
            provider_swarm,
            ErrorStreamProvider { success_count: 1 },
        ));

        let downloader_swarm = setup_downloader_and_connect(provider_addr, config).await;
        (downloader_swarm, provider_peer_id)
    }

    #[cfg(test)]
    fn setup_provider_swarm(config: Config) -> (Swarm<Behaviour>, PeerId, Multiaddr) {
        let mut provider_swarm = new_swarm_with_quic(config);
        let provider_peer_id = *provider_swarm.local_peer_id();

        let provider_addr: Multiaddr = format!(
            "/ip4/127.0.0.1/udp/{}/quic-v1",
            thread_rng().gen_range(10000..60000)
        )
        .parse()
        .unwrap();

        provider_swarm.listen_on(provider_addr.clone()).unwrap();

        (provider_swarm, provider_peer_id, provider_addr)
    }

    fn request_blocks(
        downloader_swarm: &mut Swarm<Behaviour>,
        syncs_count: usize,
        target_block: HeaderId,
        local_tip: HeaderId,
        latest_immutable_block: HeaderId,
        additional_blocks: &AdditionalBlocks,
        peer_id: PeerId,
    ) -> Vec<oneshot::Receiver<BoxedStream<Result<SerialisedBlock, ChainSyncError>>>> {
        let mut reply_receivers = Vec::new();
        for _ in 0..syncs_count {
            let (reply_sender, reply_receiver) = oneshot::channel();
            reply_receivers.push(reply_receiver);
            downloader_swarm.behaviour_mut().request_blocks(
                peer_id,
                target_block,
                local_tip,
                latest_immutable_block,
                additional_blocks.clone(),
                reply_sender,
            );
        }

        reply_receivers
    }

    fn request_tip(
        downloader_swarm: &mut Swarm<Behaviour>,
        peer_id: PeerId,
    ) -> oneshot::Receiver<Result<TipResponse, ChainSyncError>> {
        let (reply_sender, reply_receiver) = oneshot::channel();
        downloader_swarm
            .behaviour_mut()
            .request_tip(peer_id, reply_sender);
        reply_receiver
    }

    async fn wait_block_messages(
        reply_receivers: Vec<
            oneshot::Receiver<BoxedStream<Result<SerialisedBlock, ChainSyncError>>>,
        >,
    ) -> (Vec<SerialisedBlock>, Vec<ChainSyncError>) {
        let mut blocks = Vec::new();
        let mut errors = Vec::new();

        for reply_receiver in reply_receivers {
            let mut stream = match reply_receiver.await {
                Ok(stream) => stream,
                Err(e) => {
                    errors.push(ChainSyncError {
                        peer: PeerId::random(),
                        kind: ChainSyncErrorKind::ChannelReceiveError(e.to_string()),
                    });
                    continue;
                }
            };

            while let Some(result) = stream.next().await {
                match result {
                    Ok(block) => {
                        blocks.push(block);
                    }
                    Err(e) => errors.push(e),
                }
            }
        }
        (blocks, errors)
    }

    /// The limits of the tests' blocks: 4 uncles, and 2 MiB of transactions.
    const BLOCK_LIMITS: BlockLimits = BlockLimits {
        max_uncles: 4,
        max_transactions: 1024,
        max_transactions_size: 2 * 1024 * 1024,
    };

    fn new_swarm_with_quic(config: Config) -> Swarm<Behaviour> {
        let keypair = libp2p::identity::Keypair::generate_ed25519();
        #[cfg(feature = "testing-era-boundaries")]
        let local_peer_id = PeerId::from(keypair.public());
        libp2p::SwarmBuilder::with_existing_identity(keypair)
            .with_tokio()
            .with_quic()
            .with_dns()
            .unwrap()
            .with_behaviour(|_keypair| {
                Behaviour::new(
                    #[cfg(feature = "testing-era-boundaries")]
                    local_peer_id,
                    StreamProtocol::new("/tests/chain-sync"),
                    config,
                    Block::<()>::max_encoded_size(BLOCK_LIMITS),
                )
            })
            .unwrap()
            .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(10)))
            .build()
    }
}
