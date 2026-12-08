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
