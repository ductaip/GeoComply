"""Redis-mode tests against a real Redis (db 15 by default, flushed per test).

Skipped when no Redis is reachable, so `make test` needs no Docker; the CI
redis job runs them with Redis up.
"""

import json
import os

import pytest
import redis

from geo_risk import redis_mode as rm

URL = os.environ.get("TEST_REDIS_URL", "redis://localhost:6379/15")


@pytest.fixture
def r(monkeypatch):
    client = redis.Redis.from_url(URL, decode_responses=True)
    try:
        client.ping()
    except redis.ConnectionError:
        if os.environ.get("REQUIRE_REDIS") == "1":  # set in CI so a missing Redis fails loudly
            pytest.fail(f"no Redis at {URL}")
        pytest.skip(f"no Redis at {URL}")
    client.flushdb()
    monkeypatch.setenv("REDIS_URL", URL)
    yield client
    client.flushdb()


def _pending_message(r, deliveries: int) -> str:
    """Add one message and leave it unacked by a 'dead' consumer, delivered `deliveries` times."""
    rm.ensure_group(r)
    msg_id = r.xadd(rm.STREAM, {"raw": json.dumps({"session_id": "s_poison"}), "enqueued_at": 0})
    r.xreadgroup(rm.GROUP, "dead-worker", {rm.STREAM: ">"}, count=1)  # delivery 1
    if deliveries > 1:
        r.xclaim(rm.STREAM, rm.GROUP, "dead-worker", 0, [msg_id], retrycount=deliveries)
    return msg_id


def test_poison_message_goes_to_dead_letter_and_is_acked(r):
    msg_id = _pending_message(r, deliveries=3)  # XAUTOCLAIM makes it the 4th delivery
    kept = rm.claim_stale(r, "scorer-x", claim_idle=0, max_deliveries=3)

    assert kept == []
    entry = json.loads(r.hget(rm.DEAD, msg_id))
    assert entry["reasons"][0].startswith("max_deliveries_exceeded")
    assert entry["raw"]["session_id"] == "s_poison"
    assert r.xpending(rm.STREAM, rm.GROUP)["pending"] == 0  # acked
    assert r.hget(rm.STATS + "scorer-x", "poison") == "1"
    assert not r.hexists(rm.SCORES, "s_poison")


def test_message_under_the_limit_is_returned_for_scoring(r):
    msg_id = _pending_message(r, deliveries=1)  # claim makes it delivery 2 <= 3
    kept = rm.claim_stale(r, "scorer-x", claim_idle=0, max_deliveries=3)

    assert [m for m, _ in kept] == [msg_id]
    assert not r.hexists(rm.DEAD, msg_id)
    assert r.xpending(rm.STREAM, rm.GROUP)["pending"] == 1  # still owned, not yet acked
