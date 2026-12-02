# Runtime orphan recovery baseline and WP2B correction

The clean experimental branch excludes the WP2B stream-recovery correction.
The separately applicable [patch](WP2B_PRODUCTION_CORRECTION.patch) preserves
the initial candidate; the scoped correction branch carries its refined
implementation and focused regression tests. Runtime observations, fault
controls, and scenario acceptance assertions remain in place. Post-rebase
correctness review and acceptance are recorded separately below.

## Refreshed Stage A baseline after upstream rebase

The clean experimental branch was rebased onto `upstream/master` at
`b096f848aee02aee5e9f970f7fb2a4c12288e155`; the tested source commit was
`3c441a63cf0f2df8df949b5cef7f6620a231594c` plus a manifest-only restoration of
upstream's `testing-disable-proposal-publish` feature declaration. The WP2B
production correction is absent. Both requested recovery cases remain RED on
this refreshed production baseline.

### WP2B: established F0 stream interrupted at expiry

The raw wrapper run reported one scenario with 28 steps (27 passed, one
failed). The request received five responses; four valid block applications
were recorded before F1 rotation. In the requester journal, F1 rotation
completed at sequence 67, F0 expired at 68, the selected request was
interrupted at 69, and `OrphanDownloadStreamError` was recorded at 70 with
five responses received. The scenario then timed out waiting 60 seconds for
the orphan downloader's continuation. This establishes that the existing
stream interruption still loses autonomous recovery after rebase; final
convergence, finality and health acceptance did not run.

Evidence: raw output `/tmp/wp2b-stage-a-rebased-raw-20261130.log`; typed
requester journal
`/tmp/wp2b-stage-a-rebased-raw-20261130/attempt_1/NODE_2_7gQP4L/era_observations.ndjson`.
The initial RTK attempt and its artifacts are preserved separately at
`/tmp/wp2b-stage-a-rebased-20261130.log` and
`/tmp/wp2b-stage-a-rebased-first-20261130/`.

### WP2C-B: queued request first polled after rotation

The raw wrapper run reported one scenario with 31 steps (30 passed, one
failed). Initial IBD completed, then the requester queued the genuine orphan
request at local sequence 46 using F0 protocol
`/logos-blockchain/bb59ab894923af035e91a8137b609c36469e38827bab3457c233e92ffcfbb4f2/chainsync`.
The provider's F1 rotation completed at sequence 23 and the requester's at
sequence 48. The explicit release barrier preceded release at sequence 49
and first poll at 50. The actual stream-opening result at 51 was an
unsupported-protocol refusal; it reached the orphan downloader at 52 as a
closed-channel request-start failure. No F1 replacement was observed during
the 180-second window; the old transition expired at sequence 53. The
original orphan remained unresolved, so the automatic-recovery assertion
failed and final convergence, finality and health acceptance did not run.

Evidence: raw output `/tmp/wp2cb-stage-a-rebased-raw-20261130.log`; scenario
evidence and journals are in
`/tmp/wp2cb-stage-a-rebased-raw-20261130/attempt_1/`, especially
`era_boundary_recovery_evidence.ndjson`,
`NODE_1_ngIYjB/era_observations.ndjson` and
`NODE_2_q3kack/era_observations.ndjson`. The initial RTK attempt and its
artifacts are preserved at `/tmp/wp2cb-stage-a-rebased-20261130.log` and
`/tmp/wp2cb-stage-a-rebased-first-20261130/`.

These results reproduce the two distinct loss points: WP2B loses an active
download's continuation when its established stream errors, while WP2C-B loses
the orphan after the queued request fails to establish a stream. No new
production correction is included in this baseline.

## Historical extracted-baseline observations

The sections below preserve results collected before the upstream rebase.
They remain useful comparison evidence but are superseded for Stage A by the
refreshed runs above.

### WP2B: established stream interrupted at expiry

The extracted baseline failed the real-node scenario. In the first run, initial
IBD completed and the selected runtime orphan request received five responses.
The requester journal recorded F1 rotation at sequence 76, F0 expiry at 77,
interruption of the selected request at 78, and the orphan downloader stream
error at 79. No recovery was scheduled during the assertion window. The raw
rerun failed the same recovery step: one scenario, 27 passed steps, one failed.
Final convergence, finality and health assertions therefore did not run.

The first incorrect production transition is the `Downloading` stream-error
branch of `OrphanBlocksDownloader::poll_next`: it sets the state to `Idle`,
discarding the active orphan context and the last received block ID used for
continuation; this does not imply that already applied blocks were removed. The original
orphan was dequeued when the request began, so an empty pending queue leaves no
autonomous continuation. The extracted patch retains the context across the
transition and resumes from the last valid block after expiry. Its scope and
retry bounds require independent review before upstream use.

Evidence: `/tmp/wp2b-extracted-first-20261130/` contains the first attempt and
its typed journals. The raw rerun is recorded in
`/tmp/wp2b-extracted-raw-20261130.log`; a copy of its typed evidence is at
`/tmp/wp2b-extracted-raw-20261130/`. Its scenario artifacts are under
`tests/cucumber_tests/temp/cucumber_artefacts/Era boundary recovery/A_runtime_orphan_download_recovers_after_its_F0_request_expires/attempt_1/`.

### WP2C-B: queued request first polled after rotation

The first extracted-baseline execution also failed autonomous recovery. The
requester journal recorded the selected F0 request at sequence 46, requester
F1 rotation at 48, first poll at 50, an actual unsupported-protocol opening
failure at 51, and delivery of the request-start failure to the runtime orphan
downloader at 52. An explicit release barrier includes the provider's F1
rotation and precedes the first poll; the poll barrier precedes expiry. No F1
replacement was observed during the 180-second recovery window. The raw rerun
reached the same failure with one scenario, 30 passed steps and one failed.
Final convergence, finality and health assertions did not run. Evidence for
the first attempt is preserved at `/tmp/wp2cb-extracted-first-20261130/`; the
raw rerun log is `/tmp/wp2cb-extracted-raw-20261130.log` and its typed evidence
is at `/tmp/wp2cb-extracted-raw-20261130/`.

Here the first incorrect transition is the `Requesting` error branch: the
request future fails after the orphan has been dequeued, then the downloader
enters `Idle` without retaining that orphan. The network journal identifies an
unsupported protocol, but the downloader receives a closed-channel error;
identifying transition-related failures at the recovery layer needs careful
error propagation rather than assuming every request-start error is retryable.

## WP2C-B correction approach

Both failures lose the ownership of outstanding orphan work when the state
machine enters `Idle`. A shared ownership invariant and bounded continuation
policy could cover both, but the failure points differ: WP2B has an established
stream and valid partial progress, while WP2C-B has no established stream and
fails before any response. Prefer independently reviewable corrections until a
common design proves that it retains the right context, distinguishes eligible
transition failures from unrelated errors, and cannot create unbounded
retries. In either design preserve validated ancestry and request context;
test zero-progress request-start failure, partial-progress interruption,
unrelated errors, retry bounds, successful completion, and overlapping era
transitions. The experimental baseline itself contains no production
correction.

## Historical baseline validation before rebase

Both named scenarios were run individually with `testing-era-boundaries`,
automatic node selection, concurrency one and retries disabled. Each was
rerun with uncompressed output after the first failure. After those runs, the
feature wiring and the observation-only field were adjusted without changing
feature-enabled recovery behavior. The following checks then passed:

- `cargo check --locked -p logos-blockchain-chain-network-service --no-default-features`
- `cargo check --locked -p logos-blockchain-chain-network-service --features testing-era-boundaries`
- The `runtime_orphan_request_start_failure_after_rotation_leaves_downloader_idle`
  focused Nextest test.
- Workspace Clippy across all targets and features with `-D warnings`.
- `cargo +nightly-2026-09-26 fmt --all` and `taplo fmt`
- `git apply --check .era_transitions/WP2B_PRODUCTION_CORRECTION.patch`
- `git diff --check`

The three focused queued-control tests also passed before the feature-wiring
adjustment.

## WP2B correction — post-rebase review and acceptance

The baseline's first incorrect transition is the active runtime orphan's
stream-error branch entering `Idle` after its orphan has been dequeued. The
correction retains the active orphan and transition context until both a
qualifying stream interruption and the matching old-era expiry have been
observed, in either local notification order. It schedules one replacement
through the existing downloader path.

The previous candidate's Boolean flags were replaced with a small
transition-associated state (`Grace`, `Interrupted`, `Expired`, `Ready`).
Continuation context advances only after the IBD or runtime block processor
accepts the yielded block, including already-applied blocks. Rejected or
unsuccessfully applied blocks do not become resume context. This
feature-independent progress acknowledgement is shared downloader plumbing.

The post-rebase correction classifies the actual response error before
preserving work. `ChainSyncError::is_unexpected_response_eof` recognizes typed
`UnexpectedEof` from response I/O; the orphan downloader requires that typed
error and a transition-associated active download. Decode failures, provider
rejections, stream-opening failures, and arbitrary errors keep their ordinary
handling. A later rotation implicitly expires the earlier transition when its
notification is delayed or missing; it releases an already-interrupted stream
once, without replacing the active request's transition identity.

The continuation point is the last block acknowledged as applied or already
applied by the processor. Merely received, rejected, or unsuccessfully applied
blocks are not resume context. Successful completion during grace removes the
active download normally, and explicit cancellation removes its orphan. A
failed replacement request returns to the existing idle path; it does not
create an unbounded retry loop. WP2C-B request-establishment failure remains
outside this correction.

The post-rebase focused Nextest selection passed 21 tests with default features
and 21 with `testing-era-boundaries`. It covered IBD handling, typed EOF
classification, both local notification orders, continuation from accepted
progress, rejected progress, completion during grace, unrelated errors during
transition, explicit cancellation, one failed replacement attempt, and
successive rotations. The focused source test
`only_unexpected_response_eof_is_a_truncated_response` checks the actual
chain-sync packing error class.

### Post-rebase real-node results

| Scenario | Result | Evidence |
| --- | --- | --- |
| WP2B — `A runtime orphan download recovers after its F0 request expires` | **Passed**, 1 scenario, 37/37 steps. F0 stream expiry reached the runtime downloader; it resumed under F1 from the last applied block, resolved the original orphan, converged, preserved finalized ancestry, and left both nodes healthy. | Raw output: `/tmp/wp2b-corrected-raw-20261201.log`. Typed evidence: `tests/cucumber_tests/temp/cucumber_artefacts/Era boundary recovery/A_runtime_orphan_download_recovers_after_its_F0_request_expires/attempt_1/`; requester journal sequence 65 records the stream error, 66 recovery scheduling, 67 replacement request. |
| WP1 — in-flight IBD expiry | **Passed**; typed evidence verification passed. | `/tmp/wp1-corrected-20261201.log`; `tests/cucumber_tests/temp/cucumber_artefacts/Era boundary recovery/IBD_recovers_after_an_in-flight_old-era_block_request_expires/attempt_1/`. |
| WP2A — selected concurrent request expiry | **Passed**; typed evidence verification passed. | `/tmp/wp2a-corrected-20261201.log`; `tests/cucumber_tests/temp/cucumber_artefacts/Era boundary recovery/An_unselected_F0_request_completes_while_a_selected_concurrent_request_expires/attempt_1/`. |
| WP2C-A — queued IBD request | **Passed**; actual F0 unsupported-protocol opening failure reached IBD, which completed its F1 recovery; convergence and both-node health passed. | `/tmp/wp2ca-corrected-20261201.log`; `tests/cucumber_tests/temp/cucumber_artefacts/Era boundary recovery/IBD_continues_after_a_queued_F0_request_crosses_era_rotation/attempt_1/era_boundary_recovery_evidence.ndjson`. |
| WP2C-B — queued runtime orphan request | **RED**; 1 scenario, 31 steps (30 passed, 1 failed). Both F1 rotations precede first poll of the selected F0 request; the provider refuses the unsupported F0 protocol, and the failure reaches `Requesting`. No F1 request appears during the 180-second observation. The final recovery, convergence, finality, and health acceptance steps do not pass. | Raw output: `/tmp/wp2cb-corrected-raw-20261201.log`. Evidence: `tests/cucumber_tests/temp/cucumber_artefacts/Era boundary recovery/Runtime_orphan_synchronization_continues_after_a_queued_F0_request_crosses_era_rotation/attempt_1/era_boundary_recovery_evidence.ndjson`; requester journal `NODE_2_1UFQe5/era_observations.ndjson` (candidate 53, first poll 57, opening refusal 58, request-start failure 59); provider journal `NODE_1_BxiB9i/era_observations.ndjson` (F1 rotation 26). |
| A2–A4 — multiple interactions | **Passed**; typed evidence verification passed. | `/tmp/a2-a4-corrected-20261201.log`; `tests/cucumber_tests/temp/cucumber_artefacts/Era boundary recovery/Explicit_interactions_isolate_the_selected_request_across_multiple_providers_and_requesters/attempt_1/`. |

For WP2C-B, the first incorrect production transition remains the
`Requesting` error branch: the original orphan has already been dequeued, and
the request-start error moves the downloader to `Idle` without retaining that
orphan. With no pending work, the normal runtime downloader has no trigger to
start an F1 replacement. The smallest follow-up should preserve the orphan and
its missing-parent context while distinguishing a transition-related F0
opening refusal from unrelated request-start errors, then schedule one bounded
current-era replacement. Focused tests should cover that typed failure path,
zero-progress retention, exact F1 replacement context, unrelated failures,
duplicate scheduling, and bounded attempts. No WP2C-B production change was
made here.
