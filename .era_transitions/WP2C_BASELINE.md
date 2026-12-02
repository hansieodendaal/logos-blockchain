# WP2C queued-request investigation

## Post-rebase correction-branch outcomes

Both queued-request scenarios were run individually after the upstream rebase
and WP2B correction review, with `testing-era-boundaries`, automatic node
selection, concurrency 1, and retries 0.

### WP2C-A — queued IBD

**Passed.** The evidence proves a genuine F0 IBD request was queued and left
unpolled while both selected nodes rotated to F1. The requester then first
polled the retained F0 future; the provider refused its unsupported F0 stream,
and the failure reached the IBD downloader. Normal IBD initiated and completed
the F1 replacement without a test-side retry. The original target was on the
resulting canonical ancestry, and convergence and both-node health passed.
Typed evidence verification passed.

- RTK wrapper capture: `/tmp/wp2ca-corrected-20261201.log`.
- Scenario evidence: `tests/cucumber_tests/temp/cucumber_artefacts/Era boundary recovery/IBD_continues_after_a_queued_F0_request_crosses_era_rotation/attempt_1/era_boundary_recovery_evidence.ndjson`.
- Requester journal: `.../attempt_1/NODE_2_X30Og4/era_observations.ndjson`.
- Provider journal: `.../attempt_1/NODE_1_jo7fmY/era_observations.ndjson`.

### WP2C-B — queued runtime orphan

**RED.** This result is independent of WP2B's established-stream recovery
correction. Initial IBD completed and a genuine missing-parent orphan was
queued as local request 3 under the captured F0 protocol. The typed evidence
records provider F1 rotation at sequence 26, requester F1 rotation at 55,
first poll of the original F0 future at 57, an actual unsupported-protocol
opening refusal at 58, and delivery to the orphan downloader at 59 as a
request-start failure. No F1 replacement was initiated during the 180-second
observation window. The run ended with one recovery assertion failed; the
original orphan remained unresolved, so convergence, finality, and health were
not accepted for this scenario.

- Initial RTK wrapper result: `/tmp/wp2cb-corrected-20261201.log` (nonzero, as
  expected for the recovery assertion).
- Raw diagnostic result: `/tmp/wp2cb-corrected-raw-20261201.log` (one scenario,
  31 steps: 30 passed, 1 failed).
- Scenario evidence:
  `tests/cucumber_tests/temp/cucumber_artefacts/Era boundary recovery/Runtime_orphan_synchronization_continues_after_a_queued_F0_request_crosses_era_rotation/attempt_1/era_boundary_recovery_evidence.ndjson`.
- Requester journal: `.../attempt_1/NODE_2_1UFQe5/era_observations.ndjson`.
- Provider journal: `.../attempt_1/NODE_1_BxiB9i/era_observations.ndjson`.

The production loss point is the runtime orphan downloader's `Requesting`
error branch: the original orphan has already been dequeued, and the failed
request start transitions to `Idle` without retaining its orphan context. The
WP2B correction deliberately leaves that branch unchanged. A follow-up should
retain the orphan and missing-parent context and initiate one bounded F1
replacement only for an eligible transition-related F0 opening failure; it
must preserve ordinary handling for unrelated request-start errors.

## Stage A baseline outcome before WP2B correction acceptance

On the rebased experimental baseline at
`3c441a63cf0f2df8df949b5cef7f6620a231594c`, WP2C-B is **RED**. Its typed
evidence proves the request was queued unpolled under F0, both participants
rotated to F1 before release, the original F0 stream opening was refused, and
the failure reached the runtime orphan downloader. No automatic F1 replacement
appeared during the 180-second window. The raw result is
`/tmp/wp2cb-stage-a-rebased-raw-20261130.log`, with typed evidence in
`/tmp/wp2cb-stage-a-rebased-raw-20261130/attempt_1/`. See
[ORPHAN_RECOVERY_BASELINE.md](ORPHAN_RECOVERY_BASELINE.md) for the exact
per-node sequences and failure classification.

WP2C-A was **not rerun** on this refreshed baseline. Its earlier reported pass
was collected before the upstream rebase and is not a refreshed baseline
result. Do not infer its current behavior from that historical execution.

## Previous pre-rebase results

The historical runs reported a pass for queued IBD and RED for runtime orphan
recovery. Those results used earlier source revisions and are retained below
as comparison evidence only.

These initial results used the WP2B correction. Subsequent WP2B extraction and
independent baseline results are recorded in
[ORPHAN_RECOVERY_BASELINE.md](ORPHAN_RECOVERY_BASELINE.md).

The runtime-orphan scenario was rerun against the refined WP2B correction on
2026-11-30. It reproduced the same independent request-start failure: the
queued F0 future was released after both F1 rotations, first polled using its
captured F0 protocol, and refused by the provider. The error reached the
orphan downloader, but no F1 replacement was observed during the 180-second
window. This remains RED and does not contradict WP2B's established-stream
recovery correction; details and evidence paths are in
[ORPHAN_RECOVERY_BASELINE.md](ORPHAN_RECOVERY_BASELINE.md).

## Gate 0: invariant and baseline

- Experimental branch: `ho_eras_cucumber_feature`, baseline HEAD
  `885f472f24a2dad6ba67ab582360273b2bb98d8f`, a descendant of
  `58b232dc1eeca5fd838871d31f6679fb91bf6cef`. Upstream `master` observed at
  `0c0c99bee1cabbe607486e8014888b6372774a69`. PR #4026's merge commit
  `035118cfbd788d7f9102c5398552b9c52704d589` is an ancestor of HEAD.
- [Issue #3902](https://github.com/logos-blockchain/logos-blockchain/issues/3902)
  requests recovery for queued F0 downloads after both peers rotate. The
  [RFC's transition-period rules](https://github.com/logos-co/logos-lips/blob/Bedrock-RFC-Eras/docs/blockchain/raw/bedrock-eras.md#era-transition-period)
  reserve old identifiers for in-flight work and forbid new old-era requests.
- A selected request must be queued on the requester under F0, remain unpolled
  until the requester and selected provider have rotated to F1, then attempt
  the captured F0 protocol before transition expiry. The actual failure must
  reach the appropriate downloader and recovery must occur autonomously.
- Disable tip polling and uncontrolled publication on the requester; constrain
  peer selection and distinguish initial IBD from runtime orphan download.
  An independent barrier must establish both participants' rotations before
  release. A test-side re-enqueue, republication, restart, or unrelated download
  cannot establish recovery.
- `SyncProtocolState::request_blocks` captures the protocol and inserts the
  future into `sending_blocks_requests`. `OldEra::new` retains ongoing
  requests while dropping the incoming-stream listener. The selected future
  calls `open_stream` when first polled; an opening error drops its reply sender.
  The existing requester-start observation occurs after successful opening and
  therefore cannot establish this queued or failed-opening lifecycle.

A focused two-swarm test queues one request before rotating both behaviours,
then observes the reply channel closing after the swarms resume polling:
`rtk cargo nextest run -p logos-blockchain-cryptarchia-sync --lib queued_old_era_request_loses_reply_after_both_swarms_rotate`
(one passed, 26 skipped). It does not record the precise stream-opening error,
exercise the production downloaders, or prove a real-node recovery outcome.

An existing in-flight IBD regression ran with `testing-era-boundaries`, automatic node resolution, concurrency
one and retries zero. It exited successfully and its typed evidence verifier
passed in `tests/cucumber_tests/temp/cucumber_artefacts/Era boundary recovery/IBD_recovers_after_an_in-flight_old-era_block_request_expires/attempt_1/`.
The captured output did not display a scenario-count summary. This run is compatibility evidence
for the existing in-flight scenario, not a WP2C queued-request result.
The post-change regression rerun also exited successfully, with its typed
evidence verifier passing in the same scenario artifact location.

The first existing concurrent-request regression attempt failed before the
request lifecycle: the provider produced 22 of 24 required blocks within 120
seconds. The runner reported one scenario and 17 steps. The attempt is preserved
at `/tmp/wp2c-wp2a-initial-20261127`. The raw diagnostic rerun reproduced the
same precondition failure (one scenario, 16 passed steps and one failed step);
its output is `/tmp/wp2c-wp2a-raw-20261127.log`. This failure does not establish
a recovery regression or its cause.
The post-change rerun subsequently passed its typed evidence verifier in
`tests/cucumber_tests/temp/cucumber_artefacts/Era boundary recovery/An_unselected_F0_request_completes_while_a_selected_concurrent_request_expires/attempt_1/`.

The existing in-flight runtime-orphan regression exited successfully with a
passed typed evidence verifier under the same scenario settings. Its artifacts
are preserved at `/tmp/wp2b-before-extraction-20261129/`.
The captured output did not display a scenario-count summary. This is not a queued-request
recovery result.

Workspace Clippy with `-D warnings` passed with `CARGO_INCREMENTAL=0` after an
earlier run encountered a Rust incremental-compilation internal compiler error.

The existing multi-interaction regression reached F1 replacement and IBD
completion, then failed its convergence deadline with NODE_1/NODE_2 at height
88 and NODE_3/NODE_4 at height 94. The first attempt is preserved at
`/tmp/wp2c-a2a4-initial-20261127`. The raw diagnostic rerun passed one scenario
and all 38 steps, with typed evidence verification; its output is
`/tmp/wp2c-a2a4-raw-20261127.log`. The initial observation does not establish
the cause of the convergence failure.

## IBD

The required invariant is autonomous replacement under F1 and completion of
IBD, with convergence, finalized ancestry and health independently checked.
The real-node scenario passed with `testing-era-boundaries`, concurrency one,
and retries zero. The selected requester recorded the F0 request at sequence 2,
its F1 rotation at 4, first poll at 6, unsupported-protocol opening failure at
7 and delivery to IBD at 8. The release barrier references the provider's F1
rotation. IBD initiated an F1 request at sequence 9, the provider accepted and
completed it, and IBD completed at sequence 103. The original target was on
the resulting canonical ancestry; convergence, finalized ancestry, health and
the scenario evidence verifier passed. The later IBD requests in that run
reflect advancing provider tips rather than repeated failures.

The raw rerun after the marker-isolation change passed one scenario and all
32 steps; its output is `/tmp/wp2c-ibd-final-20261129.log`. The first attempt
is preserved in `/tmp/wp2c-ibd-initial-20261129/`; the rerun's artifacts are in
`tests/cucumber_tests/temp/cucumber_artefacts/Era boundary recovery/IBD_continues_after_a_queued_F0_request_crosses_era_rotation/attempt_1/`.
Result: **passed** for the tested topology.

## Runtime orphan

The required invariant is autonomous recovery of the original missing-ancestry
orphan without a test-side trigger. The real-node scenario completed initial
IBD, observed missing-parent orphan
`2de5438953e5014b2511b63935fecd07ef48e7926a080880b882b1e350f8a46c`,
and queued its F0 request at requester sequence 48. An explicit barrier
recorded both F1 rotations before release; requester sequence 52 records the
first poll, 53 records a real unsupported-protocol opening failure, and 54
records its delivery to the runtime orphan downloader. No F1 request was
observed during the following 180 seconds. The scenario failed its recovery
assertion: one scenario, 31 steps, 30 passed and one failed. The final
convergence, finality and health steps did not execute. This establishes a
failed recovery within the observed window, not that no possible external
future event could ever trigger recovery.

The first incorrect state transition is in `OrphanBlocksDownloader::poll_next`:
the orphan has already been removed from `pending_orphans_queue` when it enters
`Requesting`; a request-start error discards that request context and sets the
downloader to `Idle`. With an empty queue, `should_poll()` is false, so that
downloader has no retained work to initiate a replacement by itself. The
feature-independent characterization test
`runtime_orphan_request_start_failure_after_rotation_leaves_downloader_idle`
exercises that state transition using a mock adapter with no response. It does
not establish the real network failure by itself; the real-node journal supplies
that missing evidence. Result: **RED** for the requested autonomous recovery.

The focused test passed with:
`rtk cargo nextest run -p logos-blockchain-chain-network-service --lib runtime_orphan_request_start_failure_after_rotation_leaves_downloader_idle`
(one passed, 45 skipped). This test asserts current behavior, not the desired
recovery invariant, and must be revised if a production correction is made.

The smallest proposed correction is to retain the orphan and request context
through `Requesting` and schedule a bounded retry for the qualifying
transition-related opening failure. Focused tests should cover retention and
automatic F1 retry, successful removal on completion, bounded attempts, and
unchanged handling of unrelated errors. This design still needs review of how
the transition-specific failure is propagated through the existing adapter.
No production correction is included here.

First-run evidence: `/tmp/wp2c-orphan-initial-20261129/`, including
`era_boundary_recovery_evidence.ndjson` and the requester/provider journals.
The captured runner log is `/tmp/wp2c-orphan-initial-20261129.log`.
A raw diagnostic rerun also reached the intended failure and observed no F1
request during 180 seconds: one scenario, 30 passed steps and one failed step.
Its log is `/tmp/wp2c-orphan-raw-fresh-20261129.log` and its typed evidence is
preserved in `/tmp/wp2c-orphan-raw-fresh-20261129/`.
An intervening diagnostic attempt stopped before the requester started because
a marker from the previous attempt remained in the artifact directory. The
control now uses exclusive, scenario-context-specific marker paths.
After that change, the final run again reached the F0 opening failure and
recorded no F1 replacement during the 180-second window. It failed one of 31
steps in one scenario. Its log is `/tmp/wp2c-orphan-final-20261129.log`; its
typed evidence is preserved at `/tmp/wp2cb-before-extraction-20261129/`.

## Experimental controls

An experimental hold now wraps a matching future in the actual pending
collection, retaining its captured protocol. An optional arming file can defer
selection until initial IBD has completed. It emits candidate, release,
first-poll and stream-opening-failure observations; rotation completion and
downloader request-start failures have separate observations. A focused
two-swarm scheduling test and a selector/arming test passed under
`testing-era-boundaries`. Both Cucumber scenarios now configure the hold from
participant bindings, establish orchestration barriers and check correlated
failure and replacement events. The real-node classifications and their
limitations are recorded above.
