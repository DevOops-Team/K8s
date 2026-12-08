# REJECTED JobSet annotation contract (GPU-380)

In execute mode, the recovery controller projects a persisted `REJECTED`
decision onto the **management cluster** JobSet in `job_namespace` (normally
`training`). This is a refusal notification, not authorization to restart,
advance generation, or create a RelocationRequest.

| Annotation | Value |
|---|---|
| `devoops/recovery-state` | `REJECTED` |
| `devoops/recovery-event-id` | Original classifier event ID |
| `devoops/recovery-generation` | Original execution generation, decimal string |
| `devoops/recovery-reason` | Persisted decision reason, at most 1024 characters |

The target is `job-{job_id}-g{generation:04d}`. Its namespace, name, job and
generation labels must match. When event/placement metadata supplies the
management JobSet UID, that must match too. PATCH includes the UID and
resourceVersion from GET so concurrent edits or recreation cause a retry.
A newer fencing/placement generation, missing/deleting object, or identity
mismatch is skipped and audited. No JobSet is created. The first refusal
marker for a JobSet generation is retained on duplicate or later refusals;
other decision markers are not overwritten. Other annotations are preserved.

Only `REJECTED` is projected. HOLD, OBSERVED, RECOVERED and other states do not
write this marker. Observe mode never projects it. No RR or worker API is used.
The consumer must verify the live JobSet identity and generation and must not
treat this marker as a request to retry training. Dispatcher/relocator consumption
of this new contract is a separate integration; adding the marker alone does
not implement consumer behavior.

## Delivery and audit

Delivery is independent of the Kafka result outbox and its correlation wait.
API failures (including missing RBAC/403 and concurrent update/409) retain
REJECTED and retry with durable exponential backoff from 5 to 300 seconds.
Kafka results can still publish when annotation delivery fails, and an already
published result can still deliver its annotation after leader restart.
One delivery record is selected per worker pass, after urgent operations.

The inbox records `rejected_jobset_done`, `rejected_jobset_outcome`,
`rejected_jobset_at`, and on error `rejected_jobset_errors`,
`rejected_jobset_error`, `rejected_jobset_next_at`. Successful delivery or a
documented skip completes annotation delivery without changing the decision.
Existing REJECTED inbox history is eligible after upgrade; newer generations
are skipped. A missing JobSet is not retried or recreated.

## Deployment prerequisites

Before deploying this controller image, the Gitops owner must add `get` and
`patch` on `jobsets` in API group `jobset.x-k8s.io` to the management
`training` Role bound to `platform/recovery-controller`. The current
`recovery-controller-relocation` Role only grants RR access, so without this
change annotation delivery will keep retrying with HTTPError/403.
No worker kubeconfig or worker JobSet write permission is needed.

Coordinate dispatcher/relocator consumption of the four keys above before
claiming end-to-end delivery. This controller change does not edit Gitops,
deploy permissions, or change dispatcher/relocator code.

## Execution-wide refusal barrier (GPU-380)

New execute-mode refusals first CAS-write `rejected_generation`,
`rejected_event_id`, `rejected_reason`, and `rejected_at` to the existing
fencing item keyed by `job_id`. Only then is the inbox decision persisted
as REJECTED. These fields are controller-owned; no schema migration or extra
table/IAM permission is required.

The refusal update requires the current generation and matching (or absent)
owner, and no recovery claim from that same execution. Claim and generation
advance both require no matching `rejected_generation`. Since the authority
writes share the same item, a racing claim/refusal cannot both win.
A refusal that wins blocks later distinct event IDs, dedup keys and recommendations
for that execution: they remain in the inbox as IGNORED with
`execution_already_rejected`, without increasing generation/retry count or
creating an RR. Explicit user stop/cancel still follows its existing path.
Unknown identities cannot create a job-wide marker. Missing fencing authority
fails rather than publishing an unprotected execution refusal.

If claim wins first, the late refusal becomes IGNORED
(`rejection_after_recovery_claim`) and does not annotate/stop the active
recovery. A stale generation becomes STALE; a foreign owner is ignored as
`rejection_execution_identity_mismatch`. An older parent recovery tracking
a newly started generation does not prevent that new execution being refused.
The marker only applies to its generation, never another job or a newer execution.
There is no automatic clearing/retry of a refused execution.

The marker is written before the inbox transition so a crash in between remains
fail-closed. Replay retains the first marker. Existing REJECTED history is
backfilled through the bounded, one-delivery-per-pass outbox, including records
whose annotation was already delivered. This background migration is not an
instantaneous barrier for history at deployment time. It does not revoke a
recovery claim that already won, alter old audit states, or rewrite newer runs.
`rejected_execution_done` and `rejected_execution_outcome` audit that delivery.
API failures retain durable backoff and do not block the urgent recovery loop.

Validation covers reject-first/claim-first interleavings, duplicate refusal
replays, crash/restart before inbox save, foreign owner, old/new generations,
follow-up IGNORED decisions, and historical annotation backfill.
