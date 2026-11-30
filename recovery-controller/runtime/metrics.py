"""Prometheus counters for durable recovery decisions."""
from prometheus_client import Counter

HOLD_TOTAL = Counter(
    'recovery_hold_total',
    'Recovery events entering HOLD',
    ('job_id', 'reason'),
)

REJECTED_TOTAL = Counter(
    'recovery_rejected_total',
    'Recovery events entering REJECTED',
    ('job_id', 'reason'),
)

_REJECTED_REASONS = {
    'NEEDS_CONFIG_FIX': 'classifier_refuse',
    'init configuration mismatch requires correction': 'config_mismatch',
    'init fencing registration missing; do not create it': 'registration_missing',
}


def record_rejected(job_id, reason):
    if (reason or '').startswith('automatic recovery limit reached ('):
        code = 'retry_limit_reached'
    else:
        code = _REJECTED_REASONS.get(reason, 'other')
    REJECTED_TOTAL.labels(job_id=job_id or '', reason=code).inc()


def record_hold(job_id, reason):
    from recovery.hold_reason import hold_reason_code
    HOLD_TOTAL.labels(job_id=job_id or '', reason=hold_reason_code(reason)).inc()
