use std::{num::NonZeroUsize, time::Duration};
#[cfg(feature = "testing-era-boundaries")]
use std::{
    path::PathBuf,
    sync::{Arc, atomic::AtomicBool},
};

use serde::{Deserialize, Serialize};
use serde_with::{DurationMilliSeconds, serde_as};

#[serde_as]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    /// The maximum duration to wait for a peer to respond
    /// with a message.
    #[serde_as(as = "DurationMilliSeconds<u64>")]
    pub peer_response_timeout: Duration,
    /// The maximum number of inbound block download requests that can be
    /// served concurrently. The same limit separately applies to inbound
    /// requests whose message is still being read. Tip requests are not
    /// counted against the download limit.
    pub max_inbound_requests: NonZeroUsize,
    /// The maximum duration to serve one inbound block download stream, from
    /// receiving the request until the stream is closed. Unlike
    /// `peer_response_timeout`, which bounds each message, this bounds the
    /// whole download, so a peer that keeps reading slowly cannot hold a
    /// download slot indefinitely.
    #[serde_as(as = "DurationMilliSeconds<u64>")]
    pub inbound_download_stream_timeout: Duration,
    /// Experimental controls for system-level era-transition regressions.
    /// Absent by default, including in builds with the feature enabled.
    #[cfg(feature = "testing-era-boundaries")]
    #[serde(default)]
    pub testing_era_boundaries: Option<EraBoundaryTestingConfig>,
}

/// Per-node controls for the experimental era-transition tests.
///
/// When configured, every supplied selector is a required match. The response
/// hold is still one-shot per provider node: the first eligible stream matching
/// those fields can claim it. These fields do not establish uniqueness among
/// identical concurrent request contexts; typed lifecycle verification must
/// reject ambiguous evidence.
#[cfg(feature = "testing-era-boundaries")]
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct EraBoundaryTestingConfig {
    /// Optionally withhold one matching outbound block-request future until the
    /// scenario creates the release file. The protocol and peer are exact.
    pub queued_request_hold: Option<QueuedRequestHold>,
    /// Hold the provider after this many successfully sent blocks, but only if
    /// another valid block response is ready to send.
    pub hold_provider_after_blocks: Option<NonZeroUsize>,
    /// Restrict the one-shot hold to requests from this peer. An absent value
    /// preserves the original first-eligible-request behavior.
    pub hold_provider_for_peer_id: Option<String>,
    /// Restrict the hold to this exact chain-sync protocol name.
    pub hold_provider_for_protocol: Option<String>,
    /// Restrict the one-shot hold to requests whose requester tip differs from
    /// this header identity. This lets runtime-orphan tests leave genesis-tip
    /// IBD requests on the ordinary response path.
    pub hold_provider_for_requester_tip_not_equal_to: Option<String>,
    /// Restrict the hold to this local provider identity. The node's
    /// libp2p identity is checked at runtime, before any request can claim it.
    pub hold_provider_for_provider_peer_id: Option<String>,
    /// Restrict the hold to a request from this peer (the existing peer
    /// selector remains the requester identity).
    pub hold_provider_for_target: Option<String>,
    /// Restrict the hold to an exact requester's canonical tip.
    pub hold_provider_for_requester_tip: Option<String>,
    /// Restrict the hold to an exact latest immutable block.
    pub hold_provider_for_latest_immutable: Option<String>,
    /// Restrict the hold to the exact set of additional known blocks.
    pub hold_provider_for_additional_blocks: Option<Vec<String>>,
}

/// Narrow, explicitly configured control for the queued-request experiment.
#[cfg(feature = "testing-era-boundaries")]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueuedRequestHold {
    pub provider_peer_id: String,
    pub protocol: String,
    pub release_file: PathBuf,
    /// If supplied, select requests only after the scenario creates this file.
    #[serde(default)]
    pub arm_file: Option<PathBuf>,
    #[serde(default)]
    pub requester_tip_not_equal_to: Option<String>,
    #[serde(skip)]
    pub claimed: Arc<AtomicBool>,
}
