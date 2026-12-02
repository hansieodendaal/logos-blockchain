# Era-transition invariant catalogue

## Status meanings

- **Verified by reported real-node run**: the named scenario was reported to
  pass with retries disabled and typed evidence verification. This catalogue
  records that report; it does not claim a new execution by this documentation
  change.
- **Verified by focused test**: a focused unit/verifier test exercises the
  stated behavior, without establishing the complete behavior in a real node.
- **Implemented, not independently verified**: code or an assertion exists,
  but decisive evidence is not available here.
- **Partially covered**: a regression establishes a specific case but not the
  broader behavior named in the row.
- **Not yet tested**: no decisive regression establishes the behavior.
- **Outside this experiment**: another issue or workstream owns the coverage.

The six requested real-node scenarios were run on the rebased correction
branch, individually with retries disabled. WP1, WP2A, WP2B, WP2C-A, and A2–A4
passed their scenario acceptance and typed evidence verification. WP2C-B
established the queued-F0 opening refusal and failed autonomous recovery; it is
recorded as RED, not as a passing regression. The catalogue keeps each claim
within the topology and lifecycle that its scenario actually exercises.
Missing or contradictory observations fail verification; they are not
evidence that an event did not occur.

## Demonstrated scenarios

| Scenario | Status | What the regression establishes |
| --- | --- | --- |
| WP1 — `IBD recovers after an in-flight old-era block request expires` | Verified by reported real-node run | A requester starts an F0 IBD request before activation, receives and applies partial progress, remains unfinished through transition grace, observes expiry interruption, automatically replaces the request under F1, completes IBD, retains valid progress on canonical ancestry, and converges with finality continuity and healthy participants. |
| WP2A — `An unselected F0 request completes while a selected concurrent request expires` | Verified by reported real-node run | Two distinguishable F0 requests overlap at one provider. The selected requester is held after partial progress and automatically recovers after expiry; the unselected requester completes normally before expiry. This does not establish every concurrent-expiry or same-context collision case. |
| WP2B — `A runtime orphan download recovers after its F0 request expires` | Verified by post-rebase corrected real-node run; RED on the clean experimental baseline | After initial IBD, a genuine missing-ancestry block enters the normal orphan downloader. The corrected path classifies the typed response EOF, retains the original orphan and last applied ancestry point, resumes once under F1, and resolves the orphan. Convergence, finalized ancestry, participant health, and typed evidence verification passed. The clean baseline result remains recorded separately in [ORPHAN_RECOVERY_BASELINE.md](ORPHAN_RECOVERY_BASELINE.md). |
| A2–A4 — `Explicit interactions isolate the selected request across multiple providers and requesters` | Verified by reported real-node run | Two providers and two requesters participate in separately declared selected and control interactions. The selected request is faulted and recovers; the independent control request completes normally. This demonstrates isolation for that topology, not all provider/requester topologies or every same-peer request collision. |

## Shared contracts established by the framework

| Invariant | Status | Evidence and limit |
| --- | --- | --- |
| Participant and interaction bindings are explicit | Verified by reported real-node runs | Participant declarations bind named nodes to runtime directories and peer IDs. Interaction declarations bind provider/requester pairs; exactly one interaction is selected for fault control, and exactly one participant is the canonical reference. Missing, duplicate, conflicting, or invalid role bindings fail validation. |
| Selected request is correlated to the provider-local hold identity | Verified by reported real-node runs; selector edge cases verified by focused tests | Configured provider/requester peer, protocol, target, requester tip, latest immutable block, and additional-context fields are conjunctive filters. The one-shot runtime control is claimed by the first eligible matching stream; it does not census candidates before the claim. The provider hold event identifies the actual local request faulted, and lifecycle matching maps it to the requester using directional peers and full context without comparing local IDs. Identical observable contexts cannot be selected semantically; the verifier rejects ambiguous evidence, so the scenario fails closed. |
| Request IDs are local to their emitting node | Verified by focused tests and reported multi-interaction run | The verifier binds each ID to its node and correlates participants using directional peer IDs and complete relevant request context. Request context alone is not globally unique, and matching IDs across peers are never required. |
| Per-node observation order is authoritative | Verified by reported real-node runs | Typed journal sequence numbers establish local order. Wall-clock timestamps are diagnostic only and do not establish cross-process causality. Local monotonic elapsed time may measure local durations. |
| Evidence collection and verification fail closed | Verified by focused tests and reported real-node runs | Missing journals, malformed or incomplete records, sequence gaps, missing lifecycle events, ambiguous matches, and contradictory outcomes fail. Human-readable logs are diagnostic only. |
| Configuration, runtime controls, health, convergence, and finality are checked | Verified by reported real-node runs | Effective configuration and capabilities are captured; runtime publication state and hold observations are checked; canonical state, finality ancestry, and participant health are independently asserted for the scenario topology. |

## #3902 coverage boundaries

| Case | Status | Coverage boundary |
| --- | --- | --- |
| Selected F0 request expires after partial progress and recovers under F1 | Verified for IBD; prior WP2B correction passed before rebase, current acceptance pending | WP1, WP2A, and A2–A4 cover IBD; WP2B exercises normal runtime orphan ancestry recovery. Their lifecycle assertions remain distinct. |
| Another concurrent request completes normally while the selected request is held | Verified for the declared scenarios | WP2A uses one provider and two requesters; A2–A4 uses two provider/requester interactions. Neither proves all simultaneous expiry patterns. |
| Successful old-era response service during transition grace | Verified by focused test | The orphan downloader completes successfully during grace without scheduling a replacement. This focused state-machine test does not establish a real-node successful-grace topology. |
| Interruption before the first response block | Not yet tested | WP1 and WP2A preserve one response before the hold; WP2B preserves multiple blocks. No regression establishes the zero-progress interruption case. |
| Same-peer competing requests with different observable contexts, end to end | Partially covered | Focused selector/verifier tests distinguish contexts and reject identical-context ambiguity. Existing real-node scenarios demonstrate peer-targeted selection and competing traffic, but not every same-peer request competition topology. |
| Identical observable requests distinguished by an external/global request identity | Not supported | The wire protocol provides no such identity in this framework. Identical candidates fail closed instead of relying on arrival order or inventing a cross-node ID. |
| IBD work queued under F0 but first polled after both nodes rotate | Verified by post-rebase corrected real-node run | The scenario proves queueing before rotation, both F1 rotations before first poll, an actual unsupported-protocol failure on the captured F0 future, delivery to IBD, automatic F1 replacement and IBD completion. Canonical convergence and both-node health passed; see [WP2C_BASELINE.md](WP2C_BASELINE.md). |
| Runtime orphan work queued under F0 but first polled after both nodes rotate | RED after the WP2B correction | The scenario proves queue insertion before rotation, both F1 rotations before release, first poll of the retained F0 protocol, actual unsupported-protocol refusal and delivery to `Requesting`; no F1 replacement appeared during 180 seconds. The orphan is lost when request-start failure transitions the downloader to `Idle`. WP2B covers established-stream interruption, not request-establishment failure; see [ORPHAN_RECOVERY_BASELINE.md](ORPHAN_RECOVERY_BASELINE.md). |
| Outstanding `GetTip` request crosses expiry and recovers | Not yet tested | No scenario exercises this request lifecycle. |
| New F0 request rejection after rotation | Outside this experiment | Tracked separately by issue [#3854](https://github.com/logos-blockchain/logos-blockchain/issues/3854); do not infer it from these recovery cases. |
| Clock-skew-specific transition behavior | Outside this experiment | Tracked separately by issue [#3869](https://github.com/logos-blockchain/logos-blockchain/issues/3869); synchronized test runs do not establish it. |

## Evidence interpretation

Within-node event order is established by the journal sequence. Across nodes,
the verifier matches protocol identities and request context with the correct
peer direction; timestamps do not prove that one process's event preceded
another's. Provider response observations record request context and response
index, but not the response block ID. The requester independently records its
decoded/applied block identity, so the framework does not claim provider-side
block identity equality.

Convergence alone does not prove automatic recovery. Eventual health does not
prove that no request remained stranded. Provider cancellation alone does not
prove requester interruption. Each scenario requires its own selected-request
lifecycle and recovery evidence in addition to chain-state checks.
