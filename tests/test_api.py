import asyncio
import random
import uuid
from datetime import datetime, timedelta, timezone

from app.main import app

NOW = datetime.now(timezone.utc).replace(minute=30, second=0, microsecond=0) - timedelta(hours=2)
START = (NOW - timedelta(days=2)).isoformat()
END = (NOW + timedelta(hours=1)).isoformat()


def ev(event_type="call.started", quantity=1, at=NOW, event_id=None, properties=None):
    return {
        "event_id": str(event_id or uuid.uuid4()),
        "event_type": event_type,
        "quantity": quantity,
        "occurred_at": at.isoformat(),
        "properties": properties,
    }


async def summary(client, headers):
    r = await client.get("/v1/usage/summary", params={"start": START, "end": END}, headers=headers)
    assert r.status_code == 200, r.text
    return {d["event_type"]: (d["event_count"], d["quantity"]) for d in r.json()["data"]}


async def test_ingest_and_summary(client, tenant):
    headers, _ = tenant
    events = [ev("tts.characters", 100), ev("tts.characters", 50), ev("call.started", 1, properties={"a": 1})]
    r = await client.post("/v1/events", json={"events": events}, headers=headers)
    assert r.status_code == 202
    assert r.json() == {"received": 3, "inserted": 3, "duplicates": 0}
    assert await summary(client, headers) == {"call.started": (1, 1), "tts.characters": (2, 150)}


async def test_resending_is_idempotent(client, tenant):
    headers, _ = tenant
    batch = [ev(quantity=5) for _ in range(10)]
    first = await client.post("/v1/events", json={"events": batch}, headers=headers)
    again = await client.post("/v1/events", json={"events": batch + batch[:3]}, headers=headers)
    assert first.json()["inserted"] == 10
    assert again.json() == {"received": 13, "inserted": 0, "duplicates": 13}
    assert await summary(client, headers) == {"call.started": (10, 50)}


async def test_tenants_are_isolated(client, tenant):
    headers_a, _ = tenant
    r = await client.post("/v1/tenants", json={"name": "b"}, headers={"X-Admin-Token": "test-admin-token"})
    headers_b = {"X-API-Key": r.json()["api_key"]}
    shared_id = uuid.uuid4()
    await client.post("/v1/events", json={"events": [ev(event_id=shared_id, quantity=7)]}, headers=headers_a)
    # Same event_id from another tenant is a different event, not a duplicate.
    r = await client.post("/v1/events", json={"events": [ev(event_id=shared_id, quantity=9)]}, headers=headers_b)
    assert r.json()["inserted"] == 1
    assert await summary(client, headers_a) == {"call.started": (1, 7)}
    assert await summary(client, headers_b) == {"call.started": (1, 9)}
    r = await client.get("/v1/events", params={"start": START, "end": END}, headers=headers_b)
    assert [e["quantity"] for e in r.json()["data"]] == [9]


async def test_auth_and_validation(client, tenant):
    headers, _ = tenant
    assert (await client.get("/v1/usage/summary", params={"start": START, "end": END}, headers={"X-API-Key": "nope"})).status_code == 401
    too_old = ev(at=NOW - timedelta(days=400))
    assert (await client.post("/v1/events", json={"events": [too_old]}, headers=headers)).status_code == 422
    naive = ev() | {"occurred_at": "2026-01-01T00:00:00"}
    assert (await client.post("/v1/events", json={"events": [naive]}, headers=headers)).status_code == 422
    bad_type = ev(event_type="Bad Type!")
    assert (await client.post("/v1/events", json={"events": [bad_type]}, headers=headers)).status_code == 422
    big = [ev() for _ in range(1001)]
    assert (await client.post("/v1/events", json={"events": big}, headers=headers)).status_code == 413
    assert (await client.post("/v1/tenants", json={"name": "x"}, headers={"X-Admin-Token": "wrong"})).status_code == 403


async def test_timeseries_buckets(client, tenant):
    headers, _ = tenant
    h0 = NOW.replace(minute=0)
    events = [ev(quantity=1, at=h0 + timedelta(minutes=5)), ev(quantity=2, at=h0 + timedelta(minutes=55)),
              ev(quantity=4, at=h0 - timedelta(minutes=1))]
    await client.post("/v1/events", json={"events": events}, headers=headers)
    r = await client.get("/v1/usage", params={"start": START, "end": END, "granularity": "hour"}, headers=headers)
    points = {p["period"]: (p["event_count"], p["quantity"]) for p in r.json()["data"]}
    assert points == {
        (h0 - timedelta(hours=1)).isoformat().replace("+00:00", "Z"): (1, 4),
        h0.isoformat().replace("+00:00", "Z"): (2, 3),
    } or points == {
        (h0 - timedelta(hours=1)).isoformat(): (1, 4),
        h0.isoformat(): (2, 3),
    }
    r = await client.get("/v1/usage", params={"start": START, "end": END, "granularity": "day", "event_type": "nope"}, headers=headers)
    assert r.json()["data"] == []


async def test_keyset_pagination_returns_every_event_once(client, tenant):
    headers, _ = tenant
    events = [ev(at=NOW - timedelta(seconds=i % 40)) for i in range(250)]  # many equal timestamps
    await client.post("/v1/events", json={"events": events}, headers=headers)
    seen, cursor, pages = [], None, 0
    while True:
        params = {"start": START, "end": END, "limit": 100} | ({"cursor": cursor} if cursor else {})
        body = (await client.get("/v1/events", params=params, headers=headers)).json()
        seen += [e["event_id"] for e in body["data"]]
        pages += 1
        cursor = body["next_cursor"]
        if not cursor:
            break
    assert pages == 3
    assert sorted(seen) == sorted(e["event_id"] for e in events)


async def test_concurrent_writers_keep_rollup_exact(client, tenant):
    """Many concurrent batches hitting the same rollup rows, with duplicates across
    batches: rollup totals must equal the raw rows actually stored."""
    headers, tenant_id = tenant
    pool_ids = [uuid.uuid4() for _ in range(600)]
    hours = [NOW - timedelta(hours=h) for h in range(3)]
    types = ["llm.input_tokens", "llm.output_tokens", "api.request"]

    def batch():
        ids = random.sample(pool_ids, 100)
        return [ev(random.choice(types), 3, random.choice(hours), event_id=i) for i in ids]

    # Fixed attributes per id so duplicates are byte-identical resends.
    canonical = {}
    batches = []
    for _ in range(30):
        b = batch()
        for e in b:
            e.update(canonical.setdefault(e["event_id"], {k: e[k] for k in ("event_type", "occurred_at")}))
        batches.append(b)

    results = await asyncio.gather(
        *(client.post("/v1/events", json={"events": b}, headers=headers) for b in batches)
    )
    assert all(r.status_code == 202 for r in results)
    inserted = sum(r.json()["inserted"] for r in results)
    assert inserted == len(canonical)

    pool = app.state.read_pool
    raw = await pool.fetchval("SELECT count(*) FROM usage_events WHERE tenant_id = $1", tenant_id)
    hourly = await pool.fetchval("SELECT sum(event_count) FROM usage_hourly WHERE tenant_id = $1", tenant_id)
    daily = await pool.fetchval("SELECT sum(event_count) FROM usage_daily WHERE tenant_id = $1", tenant_id)
    assert raw == hourly == daily == inserted


async def test_daily_plus_edge_hours_match_raw_events(client, tenant):
    """Day/month/summary reads combine usage_daily (whole days) with usage_hourly (partial
    edge days). For many arbitrary ranges they must equal a brute-force count."""
    headers, _ = tenant
    base = NOW - timedelta(days=4)
    events = [ev(random.choice(["a.x", "b.y"]), random.randint(1, 9), base + timedelta(minutes=random.randint(0, 4 * 24 * 60)))
              for _ in range(800)]
    for i in range(0, len(events), 200):
        await client.post("/v1/events", json={"events": events[i:i + 200]}, headers=headers)

    def floor_h(t):
        return t.replace(minute=0, second=0, microsecond=0)

    for _ in range(25):
        a = base + timedelta(minutes=random.randint(0, 4 * 24 * 60))
        b = a + timedelta(minutes=random.randint(1, 4 * 24 * 60))
        lo, hi = floor_h(a), floor_h(b) + (timedelta(hours=1) if floor_h(b) != b else timedelta())
        expected = {}
        for e in events:
            t = datetime.fromisoformat(e["occurred_at"])
            if lo <= t < hi:
                c, q = expected.get(e["event_type"], (0, 0))
                expected[e["event_type"]] = (c + 1, q + e["quantity"])
        params = {"start": a.isoformat(), "end": b.isoformat()}
        r = await client.get("/v1/usage/summary", params=params, headers=headers)
        got = {d["event_type"]: (d["event_count"], d["quantity"]) for d in r.json()["data"]}
        assert got == expected, (a, b)
        r = await client.get("/v1/usage", params=params | {"granularity": "day"}, headers=headers)
        per_day = {}
        for p in r.json()["data"]:
            c, q = per_day.get(p["event_type"], (0, 0))
            per_day[p["event_type"]] = (c + p["event_count"], q + p["quantity"])
        assert per_day == expected, (a, b)
