import pytest
from httpx import AsyncClient
from app.config import settings
from app.services.click_processor import ClickProcessor, click_processor


@pytest.mark.asyncio
async def test_async_click_queue_and_batch_processing(client: AsyncClient):
    # 1. Create URL
    res = await client.post("/shorten", json={"long_url": "https://news.ycombinator.com"})
    code = res.json()["short_code"]

    # 2. Issue 3 redirects with various referrers
    await client.get(f"/{code}", headers={"referer": "https://twitter.com"}, follow_redirects=False)
    await client.get(f"/{code}", headers={"referer": "https://twitter.com"}, follow_redirects=False)
    await client.get(f"/{code}", headers={"referer": "https://google.com"}, follow_redirects=False)

    # 3. Drain batch from queue to DB
    processed = await click_processor.process_batch(batch_size=50)
    assert processed == 3

    # 4. Check Analytics endpoint
    analytics_res = await client.get(f"/analytics/{code}")
    assert analytics_res.status_code == 200
    analytics_data = analytics_res.json()

    assert analytics_data["total_clicks"] == 3
    assert analytics_data["clicks_last_24h"] == 3
    assert analytics_data["top_referrers"].get("https://twitter.com") == 2
    assert analytics_data["top_referrers"].get("https://google.com") == 1
    assert len(analytics_data["recent_clicks"]) == 3


async def _clicks(client: AsyncClient, code: str) -> int:
    return (await client.get(f"/analytics/{code}")).json()["total_clicks"]


@pytest.mark.asyncio
async def test_click_survives_worker_crash_before_commit(client: AsyncClient, monkeypatch):
    code = (await client.post("/shorten", json={"long_url": "https://example.com"})).json()["short_code"]
    await click_processor.enqueue_click(code)

    crashed = ClickProcessor(consumer="crashed")

    async def fail(rows):
        raise RuntimeError("worker died")

    monkeypatch.setattr(crashed, "_save", fail)
    with pytest.raises(RuntimeError):
        await crashed.process_batch()

    # Not idle long enough yet: another worker leaves the event alone
    other = ClickProcessor(consumer="other")
    assert await other.process_batch() == 0

    monkeypatch.setattr(settings, "CLICK_CLAIM_IDLE_MS", 0)
    assert await other.process_batch() == 1
    assert await _clicks(client, code) == 1


@pytest.mark.asyncio
async def test_redelivered_click_is_counted_once(client: AsyncClient, monkeypatch, reset_cache_and_circuit):
    """Worker dies after the database commit but before acknowledging."""
    redis = reset_cache_and_circuit
    code = (await client.post("/shorten", json={"long_url": "https://example.com"})).json()["short_code"]
    await click_processor.enqueue_click(code)

    def no_pipeline(*args, **kwargs):
        raise RuntimeError("worker died")

    with monkeypatch.context() as m:
        m.setattr(redis, "pipeline", no_pipeline)
        with pytest.raises(RuntimeError):
            await ClickProcessor(consumer="crashed").process_batch()
    assert await _clicks(client, code) == 1

    monkeypatch.setattr(settings, "CLICK_CLAIM_IDLE_MS", 0)
    assert await ClickProcessor(consumer="other").process_batch() == 1
    assert await _clicks(client, code) == 1
    assert await redis.xlen(settings.CLICK_STREAM_KEY) == 0


@pytest.mark.asyncio
async def test_long_headers_and_malformed_events_do_not_block_queue(client: AsyncClient, reset_cache_and_circuit):
    code = (await client.post("/shorten", json={"long_url": "https://example.com"})).json()["short_code"]
    await click_processor.enqueue_click(code, user_agent="x" * 5000)
    await reset_cache_and_circuit.xadd(settings.CLICK_STREAM_KEY, {"event": "not json"})

    assert await click_processor.process_batch() == 2
    assert await click_processor.process_batch() == 0
    recent = (await client.get(f"/analytics/{code}")).json()["recent_clicks"]
    assert len(recent) == 1
    assert len(recent[0]["user_agent"]) == 255
