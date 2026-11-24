"""End-to-end drill tests.

The tests run the real FastAPI application over a live server and let the
drill talk to its own origin endpoint via HTTP, so the whole path (main
download, retention, conditional backfill, SHA-256 verification) is covered.

Run with:  python -m pytest -q
"""

from __future__ import annotations

import socket
import threading
import time

import pytest
import uvicorn

from app.drill import DrillParams, DrillRun
from app.main import create_app
from app.origin import OriginStore
from app.retention import RetentionBuffer
from app.verify import BLOCK_BYTES, block_count


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@pytest.fixture()
def server():
    port = _free_port()
    app = create_app(origin_base=f"http://127.0.0.1:{port}")
    config = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
    srv = uvicorn.Server(config)
    thread = threading.Thread(target=srv.run, daemon=True)
    thread.start()
    deadline = time.time() + 10
    while not srv.started and time.time() < deadline:
        time.sleep(0.02)
    assert srv.started, "server did not start"
    try:
        yield app, f"http://127.0.0.1:{port}"
    finally:
        srv.should_exit = True
        thread.join(timeout=10)


def _run_drill(server_base: str, origin_store: OriginStore, **overrides) -> dict:
    import asyncio

    payload = {
        "size_bytes": 512 * 1024,
        "chunk_size": 32 * 1024,
        "chunk_delay_ms": 1,
        "retention_bytes": 32 * 1024,
        "retention_memory_bytes": 16 * 1024,
        "backfill_bytes": 256 * 1024,
        "pause_fraction": 0.75,
    }
    payload.update(overrides)
    params = DrillParams.from_payload(payload)

    async def go():
        run = DrillRun(params, server_base)
        run.start()
        deadline = time.time() + 30
        while run.status == "running" and time.time() < deadline:
            await asyncio.sleep(0.02)
        assert run.status != "running", "drill timed out"
        snap = run.snapshot()
        snap["origin"] = origin_store.stats()
        return snap

    return asyncio.run(go())


# ------------------------------------------------------------------ unit tests
def test_retention_buffer_spills_and_caps():
    buf = RetentionBuffer(capacity_bytes=10, memory_limit_bytes=4)
    assert buf.append(b"abcdef") == 6
    assert buf.stats()["used_memory_bytes"] == 4
    assert buf.stats()["used_disk_bytes"] == 2
    assert buf.append(b"ghijklmn") == 4  # only 4 bytes of room left
    assert buf.dropped_bytes == 4
    assert buf.used_bytes == 10
    assert buf.read(6) == b"abcdef"
    assert buf.read(100) == b"ghij"
    assert buf.used_bytes == 0
    assert buf.stats()["peak_bytes"] == 10
    buf.close()


def test_retention_buffer_memory_only():
    buf = RetentionBuffer(capacity_bytes=8, memory_limit_bytes=8)
    buf.append(b"12345678")
    assert buf.stats()["spilled"] is False
    assert buf.stats()["peak_disk_bytes"] == 0
    buf.close()


def test_origin_versions_are_equal_length_but_different():
    store = OriginStore(size=4096, chunk_size=1024)
    v1, v2 = store.get("v1"), store.get("v2")
    assert v1.size == v2.size == 4096
    assert v1.sha256 != v2.sha256
    assert v1.etag.startswith('"') and not v1.etag.startswith("W/")


# --------------------------------------------------------------- drill tests
def test_both_routes_complete_when_combined_quota_covers_tail(server):
    app, base = server
    snap = _run_drill(
        base,
        app.state.origin_store,
        retention_bytes=32 * 1024,
        backfill_bytes=256 * 1024,
    )
    assert snap["outcome"] == "both_complete"
    assert snap["fast"]["complete"] is True
    assert snap["slow"]["received_bytes"] == snap["total_bytes"]
    assert snap["slow"]["missing_segments"] == []
    assert snap["fast"]["verification"]["result"] == "match"
    assert snap["slow"]["verification"]["result"] == "match"
    assert snap["slow"]["backfill"]["etag_verified"] is True
    assert snap["slow"]["backfill"]["range_verified"] is True
    assert snap["main"]["request_count"] == 1
    assert snap["origin"]["main_requests"] == 1


def test_missing_segment_reported_when_quota_too_small(server):
    app, base = server
    snap = _run_drill(
        base,
        app.state.origin_store,
        retention_bytes=8 * 1024,
        retention_memory_bytes=4 * 1024,
        backfill_bytes=8 * 1024,
    )
    assert snap["outcome"] == "slow_missing"
    assert snap["fast"]["complete"] is True
    assert snap["fast"]["verification"]["result"] == "match"
    assert snap["slow"]["missing_segments"]
    assert snap["slow"]["verification"]["result"] == "incomplete"


def test_version_swap_during_pause_still_serves_old_version(server):
    app, base = server
    snap = _run_drill(
        base,
        app.state.origin_store,
        retention_bytes=8 * 1024,
        retention_memory_bytes=4 * 1024,
        backfill_bytes=8 * 1024,
        auto_switch_on_pause=True,
    )
    # Origin flipped to v2, but the main download and the If-Range backfill both
    # answer for v1 -- so the backfill fails the ETag check and the slow route
    # honestly reports a missing segment rather than mixing versions.
    assert snap["origin_switch"]["triggered"] is True
    assert snap["origin"]["current_version"] == "v2"
    assert snap["slow"]["backfill"]["attempted"] is True
    assert snap["slow"]["backfill"]["status"] == "rejected"
    assert snap["slow"]["backfill"]["etag_verified"] is False
    assert snap["outcome"] == "slow_missing"
    assert snap["fast"]["verification"]["result"] == "match"


def test_version_swap_with_full_retention_still_completes(server):
    app, base = server
    size = 512 * 1024
    snap = _run_drill(
        base,
        app.state.origin_store,
        size_bytes=size,
        retention_bytes=size,
        retention_memory_bytes=size,
        backfill_bytes=0,
        auto_switch_on_pause=True,
    )
    assert snap["origin_switch"]["triggered"] is True
    assert snap["slow"]["backfill"]["attempted"] is False
    assert snap["outcome"] == "both_complete"
    assert snap["slow"]["verification"]["result"] == "match"
    assert snap["fast"]["verification"]["result"] == "match"


def test_origin_serves_200_when_if_range_stale(server):
    import httpx

    app, base = server
    store: OriginStore = app.state.origin_store
    old = store.get("v1")
    with httpx.Client(base_url=base, timeout=10) as client:
        store.switch("v2")
        resp = client.get(
            "/origin/layer",
            headers={"Range": "bytes=0-99", "If-Range": old.etag},
        )
        assert resp.status_code == 200
        assert resp.headers["etag"] == store.get("v2").etag
        assert len(resp.content) == store.get("v2").size
        assert resp.headers["x-if-range-matched"] == "false"


# ------------------------------------------------------------ block checking
def _checked_drill(server, **overrides) -> dict:
    payload = {"verify_blocks": True}
    payload.update(overrides)
    return _run_drill(server[1], server[0].state.origin_store, **payload)


def test_block_verified_drill_completes_and_reports_overhead(server):
    app, base = server
    size = 512 * 1024
    snap = _checked_drill(server)
    assert snap["outcome"] == "both_complete"
    assert snap["verify"]["status"] == "ok"
    assert snap["verify"]["failed_block"] is None
    assert snap["verify"]["verified_blocks"] == block_count(size)
    assert snap["verify"]["verified_bytes"] == size
    assert snap["fast"]["verification"]["result"] == "match"
    assert snap["slow"]["verification"]["result"] == "match"
    # 8 blocks => one 256-byte manifest, exactly one extra request.
    assert snap["verify"]["manifest"]["requests"] == 1
    assert snap["verify"]["manifest"]["bytes_received"] == 8 * 32
    assert snap["origin"]["main_requests"] == 1
    assert snap["verification_overhead"]["manifest_requests"] == 1


def test_first_block_corruption_stops_before_anything_is_delivered(server):
    app, base = server
    snap = _checked_drill(server, corrupt_block_index=0)
    origin = app.state.origin_store.stats()
    assert snap["outcome"] == "block_failed"
    assert snap["stop"]["reason_kind"] == "block_invalid"
    assert snap["verify"]["failed_block"]["index"] == 0
    assert snap["verify"]["failed_block"]["start"] == 0
    assert snap["verify"]["failed_block"]["end"] == BLOCK_BYTES - 1
    assert snap["fast"]["received_bytes"] == 0
    assert snap["slow"]["received_bytes"] == 0
    assert snap["slow"]["resumed"] is False
    assert snap["slow"]["backfill"]["attempted"] is False
    # A single 4 KiB digest batch is the most it can have fetched.
    assert snap["verify"]["manifest"]["bytes_received"] <= 4096
    assert snap["verification_overhead"]["total_bytes"] <= 8 * 1024


def test_mid_stream_corruption_drops_the_block_and_everything_after(server):
    app, base = server
    snap = _checked_drill(server, corrupt_block_index=5)
    bad = snap["verify"]["failed_block"]
    assert snap["outcome"] == "block_failed"
    assert bad["index"] == 5
    assert bad["start"] == 5 * BLOCK_BYTES
    assert bad["end"] == 6 * BLOCK_BYTES - 1
    # Only the verified prefix reached the routes.
    assert snap["fast"]["received_bytes"] == 5 * BLOCK_BYTES
    assert snap["slow"]["received_bytes"] == 5 * BLOCK_BYTES
    assert snap["slow"]["resumed"] is False
    assert snap["slow"]["backfill"]["status"] == "not_needed"
    # Nothing after the bad block was delivered to the retention buffer.
    assert snap["retention"]["peak_bytes"] == 0


def test_corruption_during_backfill_stops_the_slow_route(server):
    """A bad block that only the backfill re-reads is still rejected."""
    import asyncio

    import httpx

    app, base = server
    size = 512 * 1024
    params = DrillParams.from_payload(
        {
            "size_bytes": size,
            "chunk_size": 32 * 1024,
            "chunk_delay_ms": 1,
            "retention_bytes": 8 * 1024,
            "retention_memory_bytes": 4 * 1024,
            "backfill_bytes": 256 * 1024,
            "pause_fraction": 0.75,
            "verify_blocks": True,
        }
    )

    async def go():
        run = DrillRun(params, base)
        run.start()
        deadline = time.time() + 30
        while run.status == "running" and time.time() < deadline:
            await asyncio.sleep(0.001)
            if run.phase == "backfill" and not run.backfill.get("corrupted"):
                # Damage a block the main download already delivered, so only
                # the backfill can observe it.
                app.state.origin_store.configure_corruption(7)
                run.backfill["corrupted"] = True
        assert run.status != "running"
        snap = run.snapshot()
        snap["origin"] = app.state.origin_store.stats()
        return snap

    snap = asyncio.run(go())
    assert snap["slow"]["backfill"]["attempted"] is True
    assert snap["outcome"] == "block_failed"
    assert snap["verify"]["failed_block"]["index"] == 7
    assert snap["fast"]["received_bytes"] == size  # main body already fine
    assert snap["slow"]["received_bytes"] < size


def test_version_swap_keeps_checking_against_main_download_etag(server):
    app, base = server
    snap = _checked_drill(
        server,
        retention_bytes=8 * 1024,
        retention_memory_bytes=4 * 1024,
        backfill_bytes=256 * 1024,
        auto_switch_on_pause=True,
    )
    assert snap["origin_switch"]["triggered"] is True
    assert snap["origin"]["current_version"] == "v2"
    # Digests were still resolved via the main download's strong v1 ETag.
    manifest = snap["verify"]["manifest"]
    assert manifest["etag"] == snap["main"]["etag"]
    assert manifest["etag_verified"] is True
    assert snap["verify"]["failed_block"] is None
    assert snap["slow"]["backfill"]["status"] == "rejected"
    assert snap["slow"]["backfill"]["rejected_reason"] != "digest_unavailable"
    assert snap["outcome"] == "slow_missing"
    assert snap["fast"]["verification"]["result"] == "match"


def test_unavailable_digests_are_reported_and_stop_the_drill(server, monkeypatch):
    app, base = server
    store = app.state.origin_store

    def no_digests(etag):
        return None

    monkeypatch.setattr(store, "version_by_etag", no_digests)
    snap = _checked_drill(server)
    assert snap["outcome"] == "block_failed"
    assert snap["stop"]["reason_kind"] == "block_invalid"
    assert snap["verify"]["failed_block"]["kind"] == "digest_unavailable"
    assert "无法校验" in snap["verify"]["error"]
    # Bytes already verified before the digest outage may be delivered, but
    # the reflected shard never gets anything after it.
    assert snap["slow"]["resumed"] is False
    assert snap["slow"]["backfill"]["attempted"] is False
    assert snap["fast"]["received_bytes"] < snap["total_bytes"]


def test_checked_mode_keeps_plain_get_and_range_behaviour(server):
    import httpx

    app, base = server
    store: OriginStore = app.state.origin_store
    v1 = store.get("v1")
    store.configure_corruption(0)
    with httpx.Client(base_url=base, timeout=10) as client:
        full = client.get("/origin/layer")
        assert full.status_code == 200
        assert len(full.content) == v1.size
        assert full.headers["etag"] == v1.etag
        # The damaged bytes are still the same length, but they differ.
        assert full.content[: BLOCK_BYTES] != v1.data[: BLOCK_BYTES]
        assert full.content[BLOCK_BYTES:] == v1.data[BLOCK_BYTES:]
        partial = client.get(
            "/origin/layer", headers={"Range": f"bytes=0-{BLOCK_BYTES - 1}"}
        )
        assert partial.status_code == 206
        assert len(partial.content) == BLOCK_BYTES
        assert partial.headers["content-range"] == f"bytes 0-{BLOCK_BYTES - 1}/{v1.size}"
        assert (
            partial.headers["x-content-sha256"] == v1.sha256
        )  # metadata is the original
        plain = client.get(
            "/origin/layer", headers={"Range": f"bytes={BLOCK_BYTES}-{2 * BLOCK_BYTES - 1}"}
        )
        assert plain.status_code == 206
        assert plain.content == v1.data[BLOCK_BYTES : 2 * BLOCK_BYTES]
