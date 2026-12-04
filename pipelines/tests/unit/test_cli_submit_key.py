"""Submit idempotency keys: a repeated submit returns the same run; a re-run must be asked for.

Why: 2026-12-04 the 2024 LT benchmark run failed a blocking check; after the fix, a plain submit
returned the failed run (same key). A deliberate re-run gets its own key that records when it
was asked for, so double submits stay harmless and re-runs stay visible in the key."""
from datetime import date, datetime, timezone

from atlas_pipelines.cli import submit_key


def test_plain_submits_share_one_key_and_reruns_get_their_own():
    day = date(2024, 1, 1)
    assert submit_key("p", day, "adhoc") == submit_key("p", day, "adhoc") == "cli:p:2024-01-01:adhoc"
    at = datetime(2026, 12, 4, 15, 30, 5, tzinfo=timezone.utc)
    assert submit_key("p", day, "adhoc", rerun_at=at) == "cli:p:2024-01-01:adhoc:rerun-20261204T153005Z"
    assert submit_key("p", day, "adhoc", rerun_at=at) != submit_key("p", day, "adhoc")
