"""Hosted requests with shared Atlas reservations; no secret enters URLs or logs.

Only fetch tasks call this module. A missing budget service fails closed. Charges
remain reserved after unknown outcomes. Provider rows are bounded per request.
"""
import json
import os
import time
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

from atlas_pipelines.core.http import http_get, RateLimiter
from atlas_pipelines.core.task import RetryableTaskError


def credential():
    keys = {v for v in (os.getenv('GRIDSTATUS_API_KEY'), os.getenv('GRID_STATUS')) if v}
    if len(keys) != 1:
        raise ValueError('set one consistent Grid Status credential in the local environment')
    return keys.pop()


def budget_post(action, body):
    base = os.environ.get('ATLAS_URL', 'http://127.0.0.1:8080').rstrip('/')
    if urlsplit(base).hostname not in ('127.0.0.1', 'localhost'):
        raise ValueError('request budget endpoint must be local')
    req = Request(base + '/request-budgets/gridstatus/' + action,
                  data=json.dumps(body).encode(), headers={'Content-Type': 'application/json'}, method='POST')
    with urlopen(req, timeout=10) as response:
        return json.load(response)


def fetch(dataset, params, row_limit):
    key = credential()
    permit = budget_post('reserve', {'rows': row_limit})
    # Normal inter-request spacing is short: do not consume a durable task
    # attempt just because the previous hub request finished in under 10s.
    # Long cooldowns/crashed leases return to Atlas rather than sleeping here.
    wait = permit.get('wait_seconds', 0)
    if not permit.get('token') and 0 < wait <= 10:
        time.sleep(wait + 0.1)
        permit = budget_post('reserve', {'rows': row_limit})
    if not permit.get('token'):
        raise RetryableTaskError('source_budget_wait', 'waiting for shared request slot',
                                 retry_after_s=max(1, permit.get('wait_seconds', 10)))
    result = None
    try:
        result = http_get('https://api.gridstatus.io/v1/datasets/' + dataset + '/query',
                          params, limiter=RateLimiter(6), headers={'x-api-key': key},
                          secret_headers=('x-api-key',), timeout=60, max_bytes=1048576)
        return result
    finally:
        # Unknown outcomes keep the lease until expiry, preventing immediate reuse.
        if result is not None and result.outcome != 'unknown':
            try:
                budget_post('finish', {'token': permit['token'], 'cooldown':
                            max(60, result.retry_after_s or 0) if result.status == 429 else 0})
            except OSError:
                # Keep the actual response available for immutable bronze even if
                # release acknowledgement is lost. Reservation charges remain.
                pass
