"""Independent fencing heartbeat gate; staleness is never stop evidence."""
from datetime import datetime, timezone
import math

HOLDS = {'site_heartbeat_alive', 'site_heartbeat_unknown'}


def policy_config(value=None):
    value = {} if value is None else value
    if not isinstance(value, dict) or set(value) - {'heartbeat_timeout_seconds'}:
        raise ValueError('unknown site_guard field')
    timeout = value.get('heartbeat_timeout_seconds', 300)
    if type(timeout) is not int or not 300 <= timeout <= 3600:
        raise ValueError('site_guard.heartbeat_timeout_seconds must be 300..3600')
    return {'heartbeat_timeout_seconds': timeout}


def applies(event):
    return (event.get('category') == 'site' or event.get('source') == 'site'
            or event.get('fault_type') == 'site')


def reason(event, fence, now, policy):
    if not applies(event):
        return None
    if (fence.get('generation') != event.get('generation')
            or fence.get('owner') != event.get('cluster')):
        return 'site_heartbeat_unknown'
    value = fence.get('heartbeat_at')
    try:
        if not isinstance(value, str):
            raise ValueError('timestamp required')
        stamp = datetime.fromisoformat(value.replace('Z', '+00:00'))
        if stamp.tzinfo is None or stamp.utcoffset().total_seconds() != 0:
            raise ValueError('UTC timestamp required')
        age = now - stamp.timestamp()
        if not math.isfinite(age) or age < 0:
            raise ValueError('future timestamp')
    except (ValueError, TypeError, OverflowError):
        return 'site_heartbeat_unknown'
    return 'site_heartbeat_alive' if age <= policy['heartbeat_timeout_seconds'] else None


def snapshot_condition(event, fence, values):
    if not applies(event):
        return ''
    values[':site_heartbeat'] = fence['heartbeat_at']
    # Sidecar activity between the consistent read and write invalidates this
    # decision. The next reconciliation reads and evaluates the new heartbeat.
    return ' AND heartbeat_at = :site_heartbeat AND #owner = :source'
