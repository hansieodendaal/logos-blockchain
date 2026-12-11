//! Orchestration for a block request queued before an era rotation.

use std::{
    fs::OpenOptions,
    io::Write as _,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use cucumber::{given, then, when};
use lb_cryptarchia_sync::{
    config::{EraBoundaryTestingConfig, QueuedRequestHold},
    observation::{Observation, RequestObservation},
};
use libp2p::PeerId;
use serde_json::Value;
use tokio::time::{Instant, sleep};

use super::{
    events::{
        RuntimeObservation, collect_observations, era_protocols_for_world, node_peer_id,
        observation_reference,
    },
    evidence::{append_record, evidence_is_active, record_assertion},
    scenario::{provider_name, publication_override, requester_name, set_publication},
};
use crate::cucumber::{
    error::{StepError, StepResult},
    steps::nodes::{era_boundaries::canonical_history_contains_block, start_node},
    world::{ConfigOverride, CucumberWorld},
};

fn failure(message: impl Into<String>) -> StepError {
    StepError::StepFail {
        message: message.into(),
    }
}

fn control_path(world: &CucumberWorld, name: &str) -> Result<PathBuf, StepError> {
    let context = world
        .lifecycle
        .test_context
        .as_deref()
        .filter(|context| {
            !context.is_empty() && context.bytes().all(|byte| byte.is_ascii_alphanumeric())
        })
        .ok_or_else(|| failure("scenario context is missing or invalid"))?;
    Ok(world
        .lifecycle
        .scenario_base_dir
        .join(format!("queued-request-{context}-{name}")))
}

fn create_control_marker(path: &Path, contents: &[u8]) -> StepResult {
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .and_then(|mut file| file.write_all(contents))
        .map_err(|error| failure(error.to_string()))
}

fn unique(
    events: &[RuntimeObservation],
    predicate: impl Fn(&RuntimeObservation) -> bool,
) -> Result<&RuntimeObservation, &'static str> {
    let mut found = events.iter().filter(|event| predicate(event));
    let event = found.next().ok_or("required event is missing")?;
    if found.next().is_some() {
        return Err("required event is ambiguous");
    }
    Ok(event)
}

fn local_before(first: &RuntimeObservation, second: &RuntimeObservation) -> bool {
    first.node == second.node
        && first.path == second.path
        && first.record.sequence < second.record.sequence
}

fn queued_failure<'a>(
    events: &'a [RuntimeObservation],
    requester: &str,
    f0: &str,
    orphan: bool,
) -> Result<
    (
        &'a RequestObservation,
        &'a RuntimeObservation,
        &'a RuntimeObservation,
    ),
    &'static str,
> {
    let queued = unique(events, |event| {
        event.node == requester
            && matches!(&event.record.event, Observation::QueuedRequestCandidate { request, selected: true } if request.protocol == f0)
    })?;
    let Observation::QueuedRequestCandidate { request, .. } = &queued.record.event else {
        unreachable!()
    };
    let initiating = unique(events, |event| {
        event.node == requester
            && local_before(event, queued)
            && if orphan {
                matches!(&event.record.event, Observation::OrphanDownloadRequestStarted { orphan_id, requester_tip, latest_immutable, .. } if *orphan_id == request.target && *requester_tip == request.requester_tip && *latest_immutable == request.latest_immutable)
            } else {
                matches!(&event.record.event, Observation::IbdRequestStarted { target, requester_tip, latest_immutable } if *target == request.target && *requester_tip == request.requester_tip && *latest_immutable == request.latest_immutable)
            }
    })?;
    if !local_before(initiating, queued) {
        return Err("downloader initiation did not precede queue insertion");
    }
    if orphan {
        // Publication resumes for the convergence checks after the original
        // orphan is applied. Check exclusive orphan work through that
        // application, or through the entire observed journal if it is missing.
        let applied = unique(events, |event| {
            event.node == requester
                && local_before(queued, event)
                && matches!(&event.record.event, Observation::OrphanDownloadBlockApplied { block_id } if *block_id == request.target)
        }).ok();
        let during_recovery = |event: &RuntimeObservation| {
            event.node == requester && applied.is_none_or(|applied| !local_before(applied, event))
        };
        if events
            .iter()
            .filter(|event| {
                during_recovery(event)
                    && matches!(
                        event.record.event,
                        Observation::OrphanProposalMissingParent { .. }
                    )
            })
            .count()
            != 1
        {
            return Err("runtime orphan proposals are missing or ambiguous");
        }
        if events.iter().any(|event| during_recovery(event) && matches!(&event.record.event, Observation::OrphanDownloadRequestStarted { orphan_id, .. } if *orphan_id != request.target)) {
            return Err("an unrelated runtime orphan download was observed");
        }
        let initial_ibd = unique(events, |event| {
            event.node == requester && matches!(event.record.event, Observation::IbdCompleted)
        })?;
        let proposal = unique(events, |event| {
            event.node == requester
                && matches!(&event.record.event, Observation::OrphanProposalMissingParent { orphan_id, .. } if *orphan_id == request.target)
        })?;
        if !(local_before(initial_ibd, proposal) && local_before(proposal, initiating)) {
            return Err("runtime orphan did not follow initial IBD and a missing-parent proposal");
        }
    }
    if events.iter().filter(|event| event.node == requester && matches!(&event.record.event, Observation::QueuedRequestCandidate { request: other, .. } if other.protocol == f0 && other.remote_peer == request.remote_peer)).count() != 1 {
        return Err("queued candidates are ambiguous");
    }
    let rotation = unique(events, |event| {
        event.node == requester
            && matches!(
                &event.record.event,
                Observation::EraRotationCompleted { .. }
            )
    })?;
    let released = unique(events, |event| {
        event.node == requester
            && matches!(&event.record.event, Observation::QueuedRequestReleased { request: other } if other == request)
    })?;
    let polled = unique(events, |event| {
        event.node == requester
            && matches!(&event.record.event, Observation::QueuedRequestFirstPolled { request: other } if other == request)
    })?;
    let failed = unique(events, |event| {
        event.node == requester
            && matches!(&event.record.event, Observation::RequesterStreamOpeningFailed { request: other, unsupported_protocol: true, .. } if other == request)
    })?;
    let downloader = unique(events, |event| {
        event.node == requester
            && if orphan {
                matches!(&event.record.event, Observation::OrphanRequestStartFailed { orphan_id, .. } if *orphan_id == request.target)
            } else {
                matches!(&event.record.event, Observation::IbdRequestStartFailed { target, .. } if *target == request.target)
            }
    })?;
    if !(local_before(queued, rotation)
        && local_before(rotation, released)
        && local_before(released, polled)
        && local_before(polled, failed)
        && local_before(failed, downloader))
    {
        return Err("queued request lifecycle order is contradictory");
    }
    if events.iter().any(|event| event.node == requester && matches!(&event.record.event, Observation::RequesterRequestStarted { request: other } if other == request)) {
        return Err("failed original request was also observed as successfully opened");
    }
    Ok((request, polled, downloader))
}

#[then(expr = "the queued F0 opening failure reaches the downloader within {int} seconds")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "Cucumber callbacks require a mutable world"
)]
async fn failure_reaches_downloader(world: &mut CucumberWorld, timeout_seconds: u64) -> StepResult {
    let provider = provider_name(world)?;
    let requester = requester_name(world)?;
    let (_, f0, _) = era_protocols_for_world(world, &provider)?;
    let orphan = world
        .era_transition
        .as_ref()
        .is_some_and(|state| state.orphan_recovery);
    let deadline = Instant::now() + Duration::from_secs(timeout_seconds);
    loop {
        let events = collect_observations(world, false).map_err(failure)?;
        if let Ok((request, polled, downloader)) = queued_failure(&events, &requester, &f0, orphan)
        {
            // Collect both journals again after observing the poll: this is the
            // cross-process barrier proving neither expiry preceded that poll.
            let after_poll = collect_observations(world, false).map_err(failure)?;
            if after_poll.iter().any(|event| (event.node == requester || event.node == provider) && matches!(&event.record.event, Observation::EraTransitionExpired { old_protocol, .. } if old_protocol == &f0)) {
                return Err(failure("transition expired before the post-poll barrier"));
            }
            let provider_sequence = after_poll
                .iter()
                .filter(|event| event.node == provider)
                .map(|event| event.record.sequence)
                .max()
                .ok_or_else(|| failure("provider journal is empty"))?;
            let requester_sequence = after_poll
                .iter()
                .filter(|event| event.node == requester)
                .map(|event| event.record.sequence)
                .max()
                .ok_or_else(|| failure("requester journal is empty"))?;
            append_record(
                world,
                "queued_poll_barrier",
                serde_json::json!({"request": request, "first_poll": observation_reference(polled), "downloader_failure": observation_reference(downloader), "provider_sequence": provider_sequence, "requester_sequence": requester_sequence}),
            )?;
            return record_assertion(
                world,
                "queued_opening_failure_delivered",
                true,
                "original F0 opening failed and the selected downloader observed the failure",
            );
        }
        if Instant::now() >= deadline {
            return Err(failure(
                "queued opening failure did not reach the downloader",
            ));
        }
        sleep(Duration::from_millis(100)).await;
    }
}

#[then("all queued-recovery participants remain healthy")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "Cucumber callbacks require a mutable world"
)]
async fn queued_health(world: &mut CucumberWorld) -> StepResult {
    for participant in super::scenario::participants(world)?.keys() {
        let node = world
            .nodes_info
            .get(participant)
            .ok_or_else(|| failure("participant node missing"))?;
        let consensus = node
            .client
            .consensus_info()
            .await
            .map_err(|error| failure(error.to_string()))?;
        let network = node
            .client
            .network_info()
            .await
            .map_err(|error| failure(error.to_string()))?;
        append_record(
            world,
            "node_health",
            serde_json::json!({"node": participant, "peer_id": network.peer_id.to_string(), "height": consensus.cryptarchia_info.height, "status": "healthy"}),
        )?;
    }
    record_assertion(
        world,
        "queued_node_health",
        true,
        "all participants answer consensus and network requests",
    )
}

#[expect(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    clippy::suspicious_operation_groupings,
    reason = "the evidence gate checks participant, protocol and path bindings together"
)]
pub(super) fn verify_queued_evidence(
    world: &CucumberWorld,
    events: &[RuntimeObservation],
    provider: &str,
    requester: &str,
    f0: &str,
    f1: &str,
    records: &[Value],
    shared: &[Value],
) -> Result<(), Vec<String>> {
    let mut errors = Vec::new();
    let Some(provider_peer) = node_peer_id(world, provider) else {
        return Err(vec!["provider identity missing".into()]);
    };
    let Some(requester_peer) = node_peer_id(world, requester) else {
        return Err(vec!["requester identity missing".into()]);
    };
    let orphan = world
        .era_transition
        .as_ref()
        .is_some_and(|state| state.orphan_recovery);
    let selected_peer = super::evidence::node_config_value(world, requester, "network.backend.swarm.chain_sync.testing_era_boundaries.queued_request_hold.provider_peer_id").and_then(|value| value.as_str().map(str::to_owned));
    let selected_protocol = super::evidence::node_config_value(
        world,
        requester,
        "network.backend.swarm.chain_sync.testing_era_boundaries.queued_request_hold.protocol",
    )
    .and_then(|value| value.as_str().map(str::to_owned));
    let polling = super::evidence::node_config_value(
        world,
        requester,
        "cryptarchia.network.sync.tip_poll.enabled",
    )
    .and_then(|value| value.as_bool());
    if selected_peer.as_deref() != Some(provider_peer.as_str())
        || selected_protocol.as_deref() != Some(f0)
        || polling != Some(false)
    {
        errors.push("effective requester hold selector or tip-poll setting is incorrect".into());
    }
    let release_path = control_path(world, "release").map_err(|error| vec![error.to_string()])?;
    let configured_release = super::evidence::node_config_value(
        world,
        requester,
        "network.backend.swarm.chain_sync.testing_era_boundaries.queued_request_hold.release_file",
    )
    .and_then(|value| value.as_str().map(str::to_owned));
    let configured_arm = super::evidence::node_config_value(
        world,
        requester,
        "network.backend.swarm.chain_sync.testing_era_boundaries.queued_request_hold.arm_file",
    )
    .and_then(|value| value.as_str().map(str::to_owned));
    let expected_arm = orphan
        .then(|| control_path(world, "arm"))
        .transpose()
        .map_err(|error| vec![error.to_string()])?
        .map(|path| path.to_string_lossy().into_owned());
    let provider_hold = super::evidence::node_config_value(
        world,
        provider,
        "network.backend.swarm.chain_sync.testing_era_boundaries.queued_request_hold",
    );
    if configured_release.as_deref() != release_path.to_str()
        || configured_arm != expected_arm
        || provider_hold.is_some_and(|value| !value.is_null())
    {
        errors.push("effective queue control paths or provider configuration are incorrect".into());
    }
    let lifecycle = queued_failure(events, requester, f0, orphan);
    let replacement = queued_replacement(
        events,
        provider,
        requester,
        &provider_peer,
        &requester_peer,
        f0,
        f1,
        orphan,
    );
    if let Err(error) = &lifecycle {
        errors.push((*error).to_owned());
    }
    if let Err(error) = &replacement {
        errors.push((*error).to_owned());
    }
    for name in [
        "scenario_local_evidence_initialized",
        "queued_opening_failure_delivered",
        "queued_automatic_recovery",
        "canonical_convergence",
        "queued_node_health",
    ] {
        let matching: Vec<_> = records
            .iter()
            .filter(|record| {
                record.get("event").and_then(Value::as_str) == Some("assertion")
                    && record
                        .get("data")
                        .and_then(|data| data.get("assertion"))
                        .and_then(Value::as_str)
                        == Some(name)
            })
            .collect();
        if matching.len() != 1
            || matching[0]
                .get("data")
                .and_then(|data| data.get("status"))
                .and_then(Value::as_str)
                != Some("passed")
        {
            errors.push(format!("assertion {name} missing, failed or ambiguous"));
        }
    }
    let barrier = |name: &str| -> Option<&Value> {
        let mut matches = records
            .iter()
            .filter(|record| record.get("event").and_then(Value::as_str) == Some(name));
        let record = matches.next()?;
        matches.next().is_none().then_some(record)
    };
    match (
        barrier("queued_request_barrier"),
        barrier("queued_release_barrier"),
        barrier("queued_poll_barrier"),
        lifecycle,
    ) {
        (Some(queue), Some(release), Some(poll), Ok((request, polled, downloader))) => {
            let requester_id = requester_peer.parse::<PeerId>().ok();
            if requester_id.is_none_or(|peer| events.iter().any(|event| event.node == provider && matches!(&event.record.event, Observation::ProviderRequestAccepted { request: other } if same_context(request, other) && other.remote_peer.0 == peer.to_bytes()))) {
                errors.push("original F0 request was accepted or requester identity is invalid".into());
            }
            if events.iter().any(|event| event.node == requester && matches!(&event.record.event, Observation::RequesterRequestCompleted { request: other, .. } if other == request)) {
                errors.push("failed original request also completed".into());
            }
            let order = [queue, release, poll]
                .map(|record| record.get("scenario_sequence").and_then(Value::as_u64));
            if !matches!(order, [Some(a), Some(b), Some(c)] if a < b && b < c) {
                errors.push("scenario barriers are not ordered".into());
            }
            let queue_event = unique(events, |event| {
                event.node == requester
                    && matches!(&event.record.event, Observation::QueuedRequestCandidate { request: other, selected: true } if other == request)
            });
            let requester_rotation = unique(events, |event| {
                event.node == requester
                    && matches!(&event.record.event, Observation::EraRotationCompleted { new_protocol } if new_protocol == f1)
            });
            let provider_rotation = unique(events, |event| {
                event.node == provider
                    && matches!(&event.record.event, Observation::EraRotationCompleted { new_protocol } if new_protocol == f1)
            });
            if let (Ok(q), Ok(rr), Ok(pr)) = (queue_event, requester_rotation, provider_rotation) {
                let release_data = release.get("data");
                if release_data.and_then(|data| data.get("queued"))
                    != Some(&observation_reference(q))
                    || release_data.and_then(|data| data.get("requester_rotation"))
                        != Some(&observation_reference(rr))
                    || release_data.and_then(|data| data.get("provider_rotation"))
                        != Some(&observation_reference(pr))
                    || queue.get("data").and_then(|data| data.get("queued"))
                        != Some(&observation_reference(q))
                {
                    errors.push("release barrier references do not match node journals".into());
                }
            } else {
                errors.push("queue or rotation references are missing or ambiguous".into());
            }
            let poll_data = poll.get("data");
            if poll_data.and_then(|data| data.get("first_poll"))
                != Some(&observation_reference(polled))
                || poll_data.and_then(|data| data.get("downloader_failure"))
                    != Some(&observation_reference(downloader))
            {
                errors.push("post-poll barrier references do not match node journals".into());
            }
            let expected_request = serde_json::to_value(request).ok();
            if expected_request.is_none() {
                errors.push("selected request could not be serialized".into());
            }
            for record in [queue, release, poll] {
                if record.get("data").and_then(|data| data.get("request"))
                    != expected_request.as_ref()
                {
                    errors
                        .push("barrier request context does not match the selected request".into());
                }
            }
            for (node, key) in [
                (provider, "provider_sequence"),
                (requester, "requester_sequence"),
            ] {
                let Some(cursor) = poll_data
                    .and_then(|data| data.get(key))
                    .and_then(Value::as_u64)
                else {
                    errors.push(format!("missing {key}"));
                    continue;
                };
                if !events
                    .iter()
                    .any(|event| event.node == node && event.record.sequence == cursor)
                    || (node == requester && cursor < downloader.record.sequence)
                {
                    errors.push(format!("{node} post-poll journal cursor is contradictory"));
                }
                if events.iter().any(|event| event.node == node && event.record.sequence <= cursor && matches!(&event.record.event, Observation::EraTransitionExpired { old_protocol, .. } if old_protocol == f0)) { errors.push(format!("{node} expired before post-poll barrier")); }
            }
        }
        _ => errors.push("required queued orchestration barriers are missing or ambiguous".into()),
    }
    if let Ok(participants) = super::scenario::participants(world) {
        super::evidence::verify_shared_convergence(
            shared,
            participants.keys().map(String::as_str),
            &mut errors,
        );
        for participant in participants.keys() {
            let mut suppression = records
                .iter()
                .filter_map(|record| record.get("data"))
                .filter(|data| {
                    data.get("assertion").and_then(Value::as_str)
                        == Some("proposal_publishing_suppressed")
                        && data.get("node").and_then(Value::as_str) == Some(participant)
                });
            if !suppression.clone().any(|data| {
                data.get("status").and_then(Value::as_str) == Some("passed")
                    && data.get("publication_enabled").and_then(Value::as_bool) == Some(false)
            }) || suppression
                .any(|data| data.get("status").and_then(Value::as_str) == Some("failed"))
            {
                errors.push(format!(
                    "publication suppression evidence missing or contradictory for {participant}"
                ));
            }
            if !records.iter().any(|record| {
                record.get("event").and_then(Value::as_str) == Some("node_health")
                    && record
                        .get("data")
                        .and_then(|data| data.get("node"))
                        .and_then(Value::as_str)
                        == Some(participant)
                    && record
                        .get("data")
                        .and_then(|data| data.get("status"))
                        .and_then(Value::as_str)
                        == Some("healthy")
            }) {
                errors.push(format!("health evidence missing for {participant}"));
            }
        }
    } else {
        errors.push("participants missing".into());
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

fn same_context(a: &RequestObservation, b: &RequestObservation) -> bool {
    a.protocol == b.protocol
        && a.target == b.target
        && a.requester_tip == b.requester_tip
        && a.latest_immutable == b.latest_immutable
        && a.additional_blocks == b.additional_blocks
}

#[expect(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "the verifier correlates both endpoints and the selected lifecycle"
)]
fn queued_replacement<'a>(
    events: &'a [RuntimeObservation],
    provider: &str,
    requester: &str,
    provider_peer: &str,
    requester_peer: &str,
    f0: &str,
    f1: &str,
    orphan: bool,
) -> Result<(&'a RequestObservation, &'a RuntimeObservation), &'static str> {
    let (original, _, failure) = queued_failure(events, requester, f0, orphan)?;
    let provider_id = provider_peer
        .parse::<PeerId>()
        .map_err(|_| "invalid provider peer")?;
    let requester_id = requester_peer
        .parse::<PeerId>()
        .map_err(|_| "invalid requester peer")?;
    if original.remote_peer.0 != provider_id.to_bytes() {
        return Err("original request did not select the declared provider");
    }
    let initiator = events.iter().filter(|event| event.node == requester && local_before(failure, event) && if orphan {
        matches!(&event.record.event, Observation::OrphanDownloadRequestStarted { orphan_id, .. } if *orphan_id == original.target)
    } else { matches!(event.record.event, Observation::IbdRequestStarted { .. }) }).min_by_key(|event| event.record.sequence).ok_or("replacement downloader initiation missing")?;
    let (target, tip, lib) = match &initiator.record.event {
        Observation::IbdRequestStarted {
            target,
            requester_tip,
            latest_immutable,
        } => (*target, *requester_tip, *latest_immutable),
        Observation::OrphanDownloadRequestStarted {
            orphan_id,
            requester_tip,
            latest_immutable,
            ..
        } => (*orphan_id, *requester_tip, *latest_immutable),
        _ => unreachable!(),
    };
    let started = unique(events, |event| {
        event.node == requester
            && local_before(initiator, event)
            && matches!(&event.record.event, Observation::RequesterRequestStarted { request } if request.protocol == f1 && request.remote_peer.0 == provider_id.to_bytes() && request.target == target && request.requester_tip == tip && request.latest_immutable == lib)
    })?;
    let Observation::RequesterRequestStarted { request } = &started.record.event else {
        unreachable!()
    };
    let accepted = unique(events, |event| {
        event.node == provider
            && matches!(&event.record.event, Observation::ProviderRequestAccepted { request: other } if same_context(request, other) && other.remote_peer.0 == requester_id.to_bytes())
    })?;
    let provider_rotation = unique(events, |event| {
        event.node == provider
            && matches!(&event.record.event, Observation::EraRotationCompleted { new_protocol } if new_protocol == f1)
    })?;
    if !local_before(provider_rotation, accepted) {
        return Err("provider accepted replacement before F1 rotation");
    }
    let Observation::ProviderRequestAccepted {
        request: provider_request,
    } = &accepted.record.event
    else {
        unreachable!()
    };
    let provider_done = unique(events, |event| {
        event.node == provider
            && matches!(&event.record.event, Observation::ProviderRequestCompleted { request, .. } if request == provider_request)
    })?;
    let requester_done = unique(events, |event| {
        event.node == requester
            && matches!(&event.record.event, Observation::RequesterRequestCompleted { request: other, .. } if other == request)
    })?;
    let Observation::ProviderRequestCompleted { blocks_sent, .. } = &provider_done.record.event
    else {
        unreachable!()
    };
    let Observation::RequesterRequestCompleted { response_count, .. } =
        &requester_done.record.event
    else {
        unreachable!()
    };
    if *blocks_sent == 0 || blocks_sent != response_count {
        return Err("replacement response counts are empty or contradictory");
    }
    if !local_before(accepted, provider_done) || !local_before(started, requester_done) {
        return Err("replacement completion order is contradictory");
    }
    let resolved = unique(events, |event| {
        event.node == requester
            && if orphan {
                matches!(&event.record.event, Observation::OrphanDownloadCompleted { orphan_id, .. } if *orphan_id == original.target)
            } else {
                matches!(event.record.event, Observation::IbdCompleted)
            }
    })?;
    if !local_before(started, resolved) {
        return Err("synchronization completed before replacement started");
    }
    if orphan {
        let idle = unique(events, |event| {
            event.node == requester
                && matches!(&event.record.event, Observation::OrphanDownloaderIdle { orphan_id, pending_orphans: 0 } if *orphan_id == original.target)
        })?;
        if !local_before(resolved, idle) {
            return Err("orphan downloader idle evidence precedes completion");
        }
        let applied = unique(events, |event| {
            event.node == requester
                && matches!(&event.record.event, Observation::OrphanDownloadBlockApplied { block_id } if *block_id == original.target)
        })?;
        if !local_before(resolved, applied) {
            return Err("original orphan application is missing or out of order");
        }
    }
    Ok((original, resolved))
}

#[then(expr = "the requester autonomously completes queued-request recovery within {int} seconds")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "Cucumber callbacks require a mutable world"
)]
async fn queued_recovery_completes(world: &mut CucumberWorld, timeout_seconds: u64) -> StepResult {
    let provider = provider_name(world)?;
    let requester = requester_name(world)?;
    let provider_peer =
        node_peer_id(world, &provider).ok_or_else(|| failure("provider identity missing"))?;
    let requester_peer =
        node_peer_id(world, &requester).ok_or_else(|| failure("requester identity missing"))?;
    let (_, f0, f1) = era_protocols_for_world(world, &provider)?;
    let orphan = world
        .era_transition
        .as_ref()
        .is_some_and(|state| state.orphan_recovery);
    let deadline = Instant::now() + Duration::from_secs(timeout_seconds);
    loop {
        let events = collect_observations(world, false).map_err(failure)?;
        if let Ok((original, resolved)) = queued_replacement(
            &events,
            &provider,
            &requester,
            &provider_peer,
            &requester_peer,
            &f0,
            &f1,
            orphan,
        ) {
            let node = world
                .nodes_info
                .get(&requester)
                .ok_or_else(|| failure("requester node missing"))?;
            let tip = node.client.consensus_info().await?.cryptarchia_info.tip;
            let stored = node.client.block(&original.target).await?.is_some();
            let on_chain = canonical_history_contains_block(
                world,
                &requester,
                tip,
                original.target,
                Duration::from_secs(30),
            )
            .await?;
            if !stored || !on_chain {
                return Err(failure(
                    "original target is not on final requester ancestry",
                ));
            }
            append_record(
                world,
                "queued_recovery_completed",
                serde_json::json!({"original": original, "resolved": observation_reference(resolved), "final_tip": tip}),
            )?;
            return record_assertion(
                world,
                "queued_automatic_recovery",
                true,
                "F1 replacement completed and the original target is on canonical ancestry",
            );
        }
        if Instant::now() >= deadline {
            let (original, _, downloader) =
                queued_failure(&events, &requester, &f0, orphan).map_err(failure)?;
            let f1_requests: Vec<_> = events.iter().filter(|event| event.node == requester && matches!(&event.record.event, Observation::RequesterRequestStarted { request } if request.protocol == f1)).map(observation_reference).collect();
            append_record(
                world,
                "queued_recovery_deadline",
                serde_json::json!({
                    "original": original,
                    "downloader_failure": observation_reference(downloader),
                    "f1_requests": f1_requests,
                    "timeout_seconds": timeout_seconds,
                    "requester_last_sequence": events.iter().filter(|event| event.node == requester).map(|event| event.record.sequence).max(),
                    "provider_last_sequence": events.iter().filter(|event| event.node == provider).map(|event| event.record.sequence).max(),
                }),
            )?;
            record_assertion(
                world,
                "queued_automatic_recovery",
                false,
                "autonomous F1 recovery was not established before the deadline",
            )?;
            return Err(failure("autonomous F1 recovery was not established"));
        }
        sleep(Duration::from_millis(100)).await;
    }
}

#[given("era-boundary queued IBD recovery evidence is active")]
#[given("era-boundary queued orphan recovery evidence is active")]
fn queued_evidence_is_active(
    world: &mut CucumberWorld,
    step: &cucumber::gherkin::Step,
) -> StepResult {
    evidence_is_active(world)?;
    let state = world
        .era_transition
        .as_mut()
        .ok_or_else(|| failure("missing experiment state"))?;
    if state.queued_recovery {
        return Err(failure("queued recovery mode was already enabled"));
    }
    state.queued_recovery = true;
    state.orphan_recovery = step.value.contains("orphan");
    Ok(())
}

#[given("I start the provider participant with queued-request evidence")]
async fn start_provider(world: &mut CucumberWorld) -> StepResult {
    let provider = provider_name(world)?;
    let overrides = [
        publication_override(world, &provider)?,
        ConfigOverride {
            path: "network.backend.swarm.chain_sync.testing_era_boundaries".into(),
            value: serde_yaml::Value::Mapping(serde_yaml::Mapping::new()),
        },
    ];
    start_node(
        world,
        "start queued-request provider",
        &provider,
        &[],
        &[],
        false,
        &overrides,
    )
    .await
}

#[when("I start the requester participant with a queued-request hold")]
async fn start_requester(world: &mut CucumberWorld) -> StepResult {
    let provider = provider_name(world)?;
    let requester = requester_name(world)?;
    let provider_peer_id =
        node_peer_id(world, &provider).ok_or_else(|| failure("provider identity missing"))?;
    let (_, protocol, _) = era_protocols_for_world(world, &provider)?;
    let release_file = control_path(world, "release")?;
    let orphan = world
        .era_transition
        .as_ref()
        .is_some_and(|state| state.orphan_recovery);
    let arm_file = orphan.then(|| control_path(world, "arm")).transpose()?;
    if release_file.exists() || arm_file.as_ref().is_some_and(|path| path.exists()) {
        return Err(failure("queued-request control file already exists"));
    }
    let settings = EraBoundaryTestingConfig {
        queued_request_hold: Some(QueuedRequestHold {
            provider_peer_id,
            protocol,
            release_file,
            arm_file,
            requester_tip_not_equal_to: None,
            claimed: Arc::default(),
        }),
        ..Default::default()
    };
    let overrides = [
        publication_override(world, &requester)?,
        ConfigOverride {
            path: "network.backend.swarm.chain_sync.testing_era_boundaries".into(),
            value: serde_yaml::to_value(settings).map_err(|error| failure(error.to_string()))?,
        },
        ConfigOverride {
            path: "cryptarchia.network.sync.tip_poll.enabled".into(),
            value: serde_yaml::Value::Bool(false),
        },
    ];
    start_node(
        world,
        "start queued-request requester",
        &requester,
        &[],
        &[provider],
        false,
        &overrides,
    )
    .await
}

#[when("I arm the queued orphan request control")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "Cucumber callbacks require a mutable world"
)]
fn arm_orphan(world: &mut CucumberWorld) -> StepResult {
    if !world
        .era_transition
        .as_ref()
        .is_some_and(|state| state.queued_recovery && state.orphan_recovery)
    {
        return Err(failure("queued orphan mode is not active"));
    }
    let path = control_path(world, "arm")?;
    create_control_marker(&path, b"armed")
}

#[when(
    expr = "the provider publishes one descendant for queued orphan synchronization within {int} seconds"
)]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "Cucumber callbacks require a mutable world"
)]
async fn publish_orphan(world: &mut CucumberWorld, timeout_seconds: u64) -> StepResult {
    let provider = provider_name(world)?;
    let requester = requester_name(world)?;
    let deadline = Instant::now() + Duration::from_secs(timeout_seconds);
    set_publication(world, &provider, true).await?;
    loop {
        let events = collect_observations(world, false).map_err(failure)?;
        let count = events
            .iter()
            .filter(|event| {
                event.node == requester
                    && matches!(
                        event.record.event,
                        Observation::OrphanProposalMissingParent { .. }
                    )
            })
            .count();
        if count != 0 || Instant::now() >= deadline {
            set_publication(world, &provider, false).await?;
            return if count == 1 {
                Ok(())
            } else {
                Err(failure(format!(
                    "expected one orphan proposal, observed {count}"
                )))
            };
        }
        sleep(Duration::from_millis(20)).await;
    }
}

#[then(expr = "the selected F0 request is queued without polling within {int} seconds")]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "Cucumber callbacks require a mutable world"
)]
async fn queued_before_rotation(world: &mut CucumberWorld, timeout_seconds: u64) -> StepResult {
    let requester = requester_name(world)?;
    let provider = provider_name(world)?;
    let peer = node_peer_id(world, &provider)
        .ok_or_else(|| failure("provider identity missing"))?
        .parse::<PeerId>()
        .map_err(|error| failure(error.to_string()))?;
    let (_, f0, _) = era_protocols_for_world(world, &provider)?;
    let deadline = Instant::now() + Duration::from_secs(timeout_seconds);
    loop {
        let events = collect_observations(world, false).map_err(failure)?;
        let candidates: Vec<_> = events.iter().filter(|event| event.node == requester && matches!(&event.record.event, Observation::QueuedRequestCandidate { request, .. } if request.protocol == f0 && request.remote_peer.0 == peer.to_bytes())).collect();
        if candidates.len() > 1 {
            return Err(failure("queued F0 request selection is ambiguous"));
        }
        if let [queued] = candidates.as_slice() {
            let Observation::QueuedRequestCandidate {
                request,
                selected: true,
            } = &queued.record.event
            else {
                return Err(failure("candidate was not selected"));
            };
            if events.iter().any(|event| event.node == requester && matches!(&event.record.event, Observation::QueuedRequestFirstPolled { request: other } if other == request)) {
                return Err(failure("selected F0 request was already polled"));
            }
            return append_record(
                world,
                "queued_request_barrier",
                serde_json::json!({"queued": observation_reference(queued), "request": request}),
            );
        }
        if Instant::now() >= deadline {
            return Err(failure("selected queued F0 request was not observed"));
        }
        sleep(Duration::from_millis(100)).await;
    }
}

#[when(
    expr = "I release the selected queued request after both participants rotate within {int} seconds"
)]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "Cucumber callbacks require a mutable world"
)]
async fn release_after_rotation(world: &mut CucumberWorld, timeout_seconds: u64) -> StepResult {
    let provider = provider_name(world)?;
    let requester = requester_name(world)?;
    let (_, f0, f1) = era_protocols_for_world(world, &provider)?;
    let deadline = Instant::now() + Duration::from_secs(timeout_seconds);
    loop {
        let events = collect_observations(world, false).map_err(failure)?;
        let candidates: Vec<_> = events.iter().filter(|event| event.node == requester && matches!(&event.record.event, Observation::QueuedRequestCandidate { request, selected: true } if request.protocol == f0)).collect();
        if candidates.len() != 1 {
            return Err(failure("selected request missing or ambiguous at release"));
        }
        let queued = candidates[0];
        let Observation::QueuedRequestCandidate { request, .. } = &queued.record.event else {
            unreachable!()
        };
        if events.iter().any(|event| (event.node == requester && matches!(&event.record.event, Observation::QueuedRequestFirstPolled { request: other } if other == request)) || matches!(&event.record.event, Observation::EraTransitionExpired { old_protocol, .. } if (event.node == requester || event.node == provider) && old_protocol == &f0)) {
            return Err(failure("request was polled or transition expired before release"));
        }
        let requester_rotations: Vec<_> = events.iter().filter(|event| event.node == requester && matches!(&event.record.event, Observation::EraRotationCompleted { new_protocol } if new_protocol == &f1)).collect();
        let provider_rotations: Vec<_> = events.iter().filter(|event| event.node == provider && matches!(&event.record.event, Observation::EraRotationCompleted { new_protocol } if new_protocol == &f1)).collect();
        if requester_rotations.len() > 1 || provider_rotations.len() > 1 {
            return Err(failure("rotation evidence is ambiguous"));
        }
        if let ([requester_rotation], [provider_rotation]) = (
            requester_rotations.as_slice(),
            provider_rotations.as_slice(),
        ) {
            if queued.record.sequence >= requester_rotation.record.sequence {
                return Err(failure("request was not queued before requester rotation"));
            }
            append_record(
                world,
                "queued_release_barrier",
                serde_json::json!({"queued": observation_reference(queued), "requester_rotation": observation_reference(requester_rotation), "provider_rotation": observation_reference(provider_rotation), "request": request}),
            )?;
            return create_control_marker(&control_path(world, "release")?, b"release");
        }
        if Instant::now() >= deadline {
            return Err(failure("both F1 rotations were not observed"));
        }
        sleep(Duration::from_millis(100)).await;
    }
}

#[cfg(test)]
mod tests {
    use lb_core::header::HeaderId;
    use lb_cryptarchia_sync::observation::{ObservationRecord, SCHEMA_VERSION};

    use super::*;

    #[test]
    fn queued_control_markers_are_exclusive_and_attempt_scoped() {
        let directory = tempfile::tempdir().unwrap();
        let mut world = CucumberWorld::default();
        world.lifecycle.scenario_base_dir = directory.path().to_path_buf();
        assert!(control_path(&world, "release").is_err());
        world.lifecycle.test_context = Some("attempt1".into());
        let first = control_path(&world, "release").unwrap();
        create_control_marker(&first, b"release").unwrap();
        assert!(create_control_marker(&first, b"release").is_err());
        world.lifecycle.test_context = Some("attempt2".into());
        let second = control_path(&world, "release").unwrap();
        assert_ne!(first, second);
        create_control_marker(&second, b"release").unwrap();
        world.lifecycle.test_context = Some("../invalid".into());
        assert!(control_path(&world, "release").is_err());
    }

    fn event(node: &str, sequence: u64, value: Observation) -> RuntimeObservation {
        RuntimeObservation {
            node: node.into(),
            peer_id: String::new(),
            path: format!("{node}.ndjson").into(),
            record: ObservationRecord {
                schema_version: SCHEMA_VERSION,
                sequence,
                timestamp_unix_ms: 0,
                elapsed_ns: sequence,
                event: value,
            },
        }
    }

    #[expect(
        clippy::too_many_lines,
        reason = "the fixture captures the complete lifecycle"
    )]
    fn fixture() -> (Vec<RuntimeObservation>, String, String) {
        let provider = PeerId::random();
        let requester = PeerId::random();
        let original = RequestObservation {
            local_request_id: 1,
            remote_peer: provider.into(),
            protocol: "f0".into(),
            target: HeaderId::from([1; 32]),
            requester_tip: HeaderId::from([2; 32]),
            latest_immutable: HeaderId::from([3; 32]),
            additional_blocks: vec![],
        };
        let replacement = RequestObservation {
            local_request_id: 2,
            protocol: "f1".into(),
            ..original.clone()
        };
        let accepted = RequestObservation {
            local_request_id: 7,
            remote_peer: requester.into(),
            ..replacement.clone()
        };
        let events = vec![
            event(
                "requester",
                1,
                Observation::IbdRequestStarted {
                    target: original.target,
                    requester_tip: original.requester_tip,
                    latest_immutable: original.latest_immutable,
                },
            ),
            event(
                "requester",
                2,
                Observation::QueuedRequestCandidate {
                    request: original.clone(),
                    selected: true,
                },
            ),
            event(
                "requester",
                3,
                Observation::EraRotationCompleted {
                    new_protocol: "f1".into(),
                },
            ),
            event(
                "requester",
                4,
                Observation::QueuedRequestReleased {
                    request: original.clone(),
                },
            ),
            event(
                "requester",
                5,
                Observation::QueuedRequestFirstPolled {
                    request: original.clone(),
                },
            ),
            event(
                "requester",
                6,
                Observation::RequesterStreamOpeningFailed {
                    request: original.clone(),
                    error: "refused".into(),
                    unsupported_protocol: true,
                },
            ),
            event(
                "requester",
                7,
                Observation::IbdRequestStartFailed {
                    target: original.target,
                    error: "closed".into(),
                },
            ),
            event(
                "requester",
                8,
                Observation::IbdRequestStarted {
                    target: replacement.target,
                    requester_tip: replacement.requester_tip,
                    latest_immutable: replacement.latest_immutable,
                },
            ),
            event(
                "requester",
                9,
                Observation::RequesterRequestStarted {
                    request: replacement.clone(),
                },
            ),
            event(
                "requester",
                10,
                Observation::RequesterRequestCompleted {
                    request: replacement,
                    response_count: 1,
                },
            ),
            event("requester", 11, Observation::IbdCompleted),
            event(
                "provider",
                1,
                Observation::EraRotationCompleted {
                    new_protocol: "f1".into(),
                },
            ),
            event(
                "provider",
                2,
                Observation::ProviderRequestAccepted {
                    request: accepted.clone(),
                },
            ),
            event(
                "provider",
                3,
                Observation::ProviderRequestCompleted {
                    request: accepted,
                    blocks_sent: 1,
                },
            ),
        ];
        (events, provider.to_string(), requester.to_string())
    }

    #[test]
    fn queued_orphan_verifier_checks_exclusivity_until_the_original_is_applied() {
        let (mut events, provider, requester) = fixture();
        let Observation::QueuedRequestCandidate { request, .. } = &events[1].record.event else {
            unreachable!()
        };
        let original = request.clone();
        let parent = HeaderId::from([4; 32]);
        let started = Observation::OrphanDownloadRequestStarted {
            orphan_id: original.target,
            missing_parent: Some(parent),
            requester_tip: original.requester_tip,
            latest_immutable: original.latest_immutable,
            known_block: None,
        };
        events[0].record.event = started.clone();
        events[6].record.event = Observation::OrphanRequestStartFailed {
            orphan_id: original.target,
            missing_parent: Some(parent),
            error: "closed".into(),
        };
        events[7].record.event = started;
        events[10].record.event = Observation::OrphanDownloadCompleted {
            orphan_id: original.target,
            blocks_received: 1,
        };
        for event in events.iter_mut().filter(|event| event.node == "requester") {
            event.record.sequence += 2;
        }
        events.push(event("requester", 1, Observation::IbdCompleted));
        events.push(event(
            "requester",
            2,
            Observation::OrphanProposalMissingParent {
                orphan_id: original.target,
                missing_parent: parent,
                requester_tip: original.requester_tip,
                latest_immutable: original.latest_immutable,
            },
        ));
        events.push(event(
            "requester",
            15,
            Observation::OrphanDownloaderIdle {
                orphan_id: original.target,
                pending_orphans: 0,
            },
        ));
        events.push(event(
            "requester",
            16,
            Observation::OrphanDownloadBlockApplied {
                block_id: original.target,
            },
        ));
        let later_proposal = event(
            "requester",
            17,
            Observation::OrphanProposalMissingParent {
                orphan_id: HeaderId::from([5; 32]),
                missing_parent: original.target,
                requester_tip: original.target,
                latest_immutable: original.latest_immutable,
            },
        );
        events.push(later_proposal);
        assert!(
            queued_replacement(
                &events,
                "provider",
                "requester",
                &provider,
                &requester,
                "f0",
                "f1",
                true
            )
            .is_ok()
        );
        events.last_mut().unwrap().record.sequence = 14;
        assert_eq!(
            queued_failure(&events, "requester", "f0", true).unwrap_err(),
            "runtime orphan proposals are missing or ambiguous"
        );
    }

    #[test]
    fn queued_lifecycle_rejects_missing_duplicate_and_contradictory_events() {
        let (events, provider, requester) = fixture();
        assert!(queued_failure(&events, "requester", "f0", false).is_ok());
        assert!(
            queued_replacement(
                &events,
                "provider",
                "requester",
                &provider,
                &requester,
                "f0",
                "f1",
                false
            )
            .is_ok()
        );
        let mut missing = events.clone();
        missing.retain(|event| {
            !matches!(
                event.record.event,
                Observation::RequesterStreamOpeningFailed { .. }
            )
        });
        assert!(queued_failure(&missing, "requester", "f0", false).is_err());
        let mut duplicate = events.clone();
        duplicate.push(events[1].clone());
        assert!(queued_failure(&duplicate, "requester", "f0", false).is_err());
        let mut contradictory = events.clone();
        contradictory[4].record.sequence = 2;
        assert!(queued_failure(&contradictory, "requester", "f0", false).is_err());
        let mut wrong_failure = events.clone();
        if let Observation::RequesterStreamOpeningFailed {
            unsupported_protocol,
            ..
        } = &mut wrong_failure[5].record.event
        {
            *unsupported_protocol = false;
        }
        assert!(queued_failure(&wrong_failure, "requester", "f0", false).is_err());
        let mut duplicate_replacement = events.clone();
        duplicate_replacement.push(events[8].clone());
        assert!(
            queued_replacement(
                &duplicate_replacement,
                "provider",
                "requester",
                &provider,
                &requester,
                "f0",
                "f1",
                false
            )
            .is_err()
        );
        let mut wrong_replacement = events;
        wrong_replacement.retain(|event| {
            !matches!(
                event.record.event,
                Observation::ProviderRequestCompleted { .. }
            )
        });
        assert!(
            queued_replacement(
                &wrong_replacement,
                "provider",
                "requester",
                &provider,
                &requester,
                "f0",
                "f1",
                false
            )
            .is_err()
        );
    }
}
