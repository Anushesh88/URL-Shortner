from concurrent.futures import ThreadPoolExecutor
import pytest
from app.config import Settings
from app.services.id_generator import (
    SnowflakeIDGenerator,
    TIMESTAMP_SHIFT,
    WORKER_ID_SHIFT,
    MAX_SEQUENCE,
    MAX_WORKER_ID,
    ClockBackwardsError,
)


def test_snowflake_id_structure():
    worker_id = 42
    gen = SnowflakeIDGenerator(worker_id=worker_id)
    new_id = gen.generate_id()

    assert new_id > 0
    # Extract worker_id from bit shifts
    extracted_worker_id = (new_id >> WORKER_ID_SHIFT) & MAX_WORKER_ID
    assert extracted_worker_id == worker_id


def test_snowflake_monotonic_increasing():
    gen = SnowflakeIDGenerator(worker_id=1)
    ids = [gen.generate_id() for _ in range(1000)]

    for i in range(len(ids) - 1):
        assert ids[i] < ids[i + 1], f"Snowflake ID is not strictly monotonic: {ids[i]} >= {ids[i+1]}"


def test_snowflake_concurrency_no_collisions():
    gen = SnowflakeIDGenerator(worker_id=7)
    num_threads = 8
    ids_per_thread = 500

    def generate_batch():
        return [gen.generate_id() for _ in range(ids_per_thread)]

    with ThreadPoolExecutor(max_workers=num_threads) as executor:
        futures = [executor.submit(generate_batch) for _ in range(num_threads)]
        all_ids = []
        for f in futures:
            all_ids.extend(f.result())

    assert len(all_ids) == num_threads * ids_per_thread
    # Ensure zero collisions
    assert len(set(all_ids)) == len(all_ids)


def test_snowflake_invalid_worker_id():
    with pytest.raises(ValueError):
        SnowflakeIDGenerator(worker_id=-1)

    with pytest.raises(ValueError):
        SnowflakeIDGenerator(worker_id=1024)


def test_small_clock_rewind_never_repeats_an_id(monkeypatch):
    gen = SnowflakeIDGenerator(worker_id=1)
    clock = iter([2_000_000_000_000, 1_999_999_999_997, 1_999_999_999_998, 2_000_000_000_000])
    monkeypatch.setattr(gen, "_current_timestamp", lambda: next(clock))
    assert gen.generate_id() < gen.generate_id()


def test_large_clock_rewind_is_refused(monkeypatch):
    gen = SnowflakeIDGenerator(worker_id=1)
    clock = iter([2_000_000_000_000, 1_999_999_990_000])
    monkeypatch.setattr(gen, "_current_timestamp", lambda: next(clock))
    gen.generate_id()
    with pytest.raises(ClockBackwardsError):
        gen.generate_id()


def test_worker_id_comes_from_statefulset_ordinal(monkeypatch):
    monkeypatch.delenv("WORKER_ID", raising=False)
    assert [Settings(POD_NAME=f"url-shortener-api-{i}").WORKER_ID for i in range(3)] == [0, 1, 2]
    assert Settings(POD_NAME="url-shortener-api-2", WORKER_ID=9).WORKER_ID == 9
    with pytest.raises(ValueError):
        Settings(POD_NAME="url-shortener-api-7d9f8-x2kqz")  # Deployment pods have no ordinal


def test_database_columns_fit_every_short_code():
    from app.models.click import ClickAnalytics
    from app.models.url import URL
    from app.services.encoding import encode

    longest = max(20, len(encode(2**63 - 1)))  # longest custom alias, longest generated code
    assert URL.short_code.type.length >= longest
    assert ClickAnalytics.short_code.type.length >= longest
