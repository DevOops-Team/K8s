"""Unleash feature flags pick which failure-judgment criterion a job uses (ADR-55, GPU-437 · GPU-439).

One flag = one judgment with several named criteria (if / else if / else). ``baseline`` is the current one
and the answer whenever the flag does not pick another. Two production strategies, checked in order:
  - "시험 라벨": context ``ffTest`` (the JobSet label devoops/ff-test) is in the allowed test names
  - "운영 비율": N% of jobs, stickiness ``jobId`` (the same job always lands on the same side)
A matching strategy's variants are the selected criteria, equal weights (1/n), stickiness ``jobId``.
A matching strategy without variants (flags made before GPU-439) means ``candidate``.

Any failure (no URL, Unleash unreachable, flag missing) means ``baseline``. The chosen criterion is
frozen in the recovery record by the caller; this module only answers "which one now".
"""
import json
import os
import re

BASELINE, CANDIDATE = 'baseline', 'candidate'
STRAGGLER_POLICY = 'recovery.straggler_policy'
FF_TEST = re.compile(r'[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?')
CRITERION = re.compile(r'[a-z0-9][a-z0-9_-]{0,31}')  # Unleash variant name = criterion name

# Straggler auto-migration thresholds (ADR-37). baseline is the behaviour before ADR-55.
STRAGGLER_BASELINE = {'min_duration_seconds': 180, 'min_gain_seconds': 1}


def _log(**fields):
    print(json.dumps(dict(component='feature-flags', **fields), ensure_ascii=False), flush=True)


def valid_ff_test(value):
    return isinstance(value, str) and len(value) <= 63 and FF_TEST.fullmatch(value) is not None


def config(value):
    """feature_flags: {url, app_name, refresh_seconds}. url empty/missing = disabled (always baseline)."""
    value = value or {}
    if not isinstance(value, dict) or set(value) - {'url', 'app_name', 'refresh_seconds'}:
        raise ValueError('feature_flags keys: url, app_name, refresh_seconds')
    result = dict(url=value.get('url') or '', app_name=value.get('app_name', 'recovery-controller'),
                  refresh_seconds=value.get('refresh_seconds', 15))
    if not isinstance(result['url'], str) or (result['url'] and not re.fullmatch(r'https?://\S+/api', result['url'])):
        raise ValueError('feature_flags.url must be an http(s) Unleash /api URL')
    if not isinstance(result['app_name'], str) or not result['app_name']:
        raise ValueError('feature_flags.app_name required')
    if type(result['refresh_seconds']) is not int or not 5 <= result['refresh_seconds'] <= 300:
        raise ValueError('feature_flags.refresh_seconds must be 5..300')
    return result


def _thresholds(name, value):
    if not isinstance(value, dict) or set(value) != {'min_duration_seconds', 'min_gain_seconds'}:
        raise ValueError(f'straggler criterion {name} needs min_duration_seconds and min_gain_seconds')
    if any(type(v) is not int or v < 1 for v in value.values()):
        raise ValueError(f'straggler criterion {name} thresholds must be positive integers')
    return dict(value)


def straggler_criteria(config):
    """Thresholds per criterion name: built-in ``baseline`` + ``straggler_criteria: {name: thresholds}``.
    ``straggler_candidate`` (before GPU-439) is the criterion ``candidate``."""
    config = config or {}
    named = config.get('straggler_criteria') or {}
    if not isinstance(named, dict):
        raise ValueError('straggler_criteria must map criterion names to thresholds')
    result = {BASELINE: dict(STRAGGLER_BASELINE)}
    if config.get('straggler_candidate') is not None:
        if CANDIDATE in named:
            raise ValueError('use straggler_criteria.candidate or straggler_candidate, not both')
        result[CANDIDATE] = _thresholds(CANDIDATE, config['straggler_candidate'])
    for name, value in named.items():
        if not isinstance(name, str) or not CRITERION.fullmatch(name) or name == BASELINE:
            raise ValueError(f'straggler criterion name {name!r}: a-z 0-9 _ - up to 32, not baseline')
        result[name] = _thresholds(name, value)
    return result


def straggler_rules(criterion, criteria):
    """Thresholds of a criterion; one the controller does not know (not configured yet) = baseline."""
    criteria = criteria or {}
    if criterion in criteria:
        return criteria[criterion]
    if criterion != BASELINE:
        _log(criterion=criterion, unknown=True, using=BASELINE)
    return STRAGGLER_BASELINE


class _MemoryCache:
    """No disk cache: the image runs as a non-root user without a writable home."""
    bootstrapped = False

    def __init__(self):
        self.data = {}

    def set(self, key, value):
        self.data[key] = value

    def mset(self, data):
        self.data.update(data)

    def get(self, key, default=None):
        return self.data.get(key, default)

    def exists(self, key):
        return key in self.data

    def destroy(self):
        self.data = {}


class Flags:
    def __init__(self, client=None):
        self.client = client

    def criterion(self, key, job_id, ff_test=None):
        """baseline or candidate for this job now. Never raises."""
        if self.client is None or not job_id:
            return BASELINE
        context = {'properties': {'jobId': job_id, 'ffTest': ff_test if valid_ff_test(ff_test) else ''}}
        try:
            variant = self.client.get_variant(key, context)
        except Exception as exc:  # The SDK must never decide a recovery; fall back to the old criterion.
            _log(flag_key=key, job_id=job_id, error=type(exc).__name__, criterion=BASELINE)
            return BASELINE
        if not isinstance(variant, dict) or variant.get('feature_enabled') is not True:
            return BASELINE
        if variant.get('enabled') is not True:
            return CANDIDATE  # a strategy matched but has no variants (flags made before GPU-439)
        name = variant.get('name')
        if isinstance(name, str) and CRITERION.fullmatch(name):
            return name
        _log(flag_key=key, job_id=job_id, invalid_variant=str(name)[:64], criterion=BASELINE)
        return BASELINE

    def close(self):
        if self.client is not None:
            try:
                self.client.destroy()
            except Exception:
                pass


def create(value, token=None):
    settings = config(value)
    token = token if token is not None else os.environ.get('UNLEASH_API_TOKEN', '')
    if not settings['url'] or not token:
        _log(enabled=False, reason='feature_flags.url or UNLEASH_API_TOKEN missing', criterion=BASELINE)
        return Flags()
    from UnleashClient import UnleashClient
    from UnleashClient.cache import BaseCache
    from UnleashClient.config import MetricsOptions, PollingOptions

    class MemoryCache(_MemoryCache, BaseCache):
        pass

    client = UnleashClient(settings['url'], settings['app_name'], api_key=token, cache=MemoryCache(),
                           mode=PollingOptions(interval=settings['refresh_seconds']),
                           metrics=MetricsOptions(disabled=True))
    try:
        client.initialize_client()
    except Exception as exc:  # Keep polling in the background; until then every answer is baseline.
        _log(enabled=True, initialized=False, error=type(exc).__name__)
    _log(enabled=True, url=settings['url'], app_name=settings['app_name'])
    return Flags(client)
