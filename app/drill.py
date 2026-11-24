"""Drill orchestration: one shared main download, two receiving routes.

Fast and slow routes both consume the *same* upstream HTTP response.  The slow
route pauses after three quarters of the layer, the gateway keeps as much of the
remaining tail as its retention budget allows, and once the fast route is done
the slow route resumes from that buffer.  Any tail bytes the gateway could not
retain are fetched from the origin with a conditional range request.  That
backfill must prove it still serves the same strong ETag and the exact byte
range the main download had; otherwise the slow route reports a missing
segment instead of silently mixing versions.
"""

from __future__ import annotations

import asyncio
import hashlib
import math
import re
import time
import uuid
from dataclasses import dataclass, field
from typing import Any, Optional

import httpx

from .retention import RetentionBuffer, describe_segments
from .verify import (
    BLOCK_BYTES,
    DIGEST_BATCH_BLOCKS,
    DIGEST_BATCH_BYTES,
    DIGEST_BYTES,
    block_count,
    block_info,
)

STRONG_ETAG_RE = re.compile(r'^"[^"]*"$')
CONTENT_RANGE_RE = re.compile(r"^bytes (\d+)-(\d+)/(\d+)$")

STATUS_IDLE = "idle"
STATUS_RUNNING = "running"
STATUS_DONE = "done"
STATUS_ERROR = "error"

PHASE_IDLE = "idle"
PHASE_MAIN = "main_download"
PHASE_PAUSED = "slow_paused"
PHASE_RESUME = "slow_resuming"
PHASE_BACKFILL = "backfill"
PHASE_BLOCK_FAILED = "block_failed"
PHASE_DONE = "complete"


def _now_iso() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()) + f".{int(time.time() * 1000) % 1000:03d}Z"


@dataclass
class DrillParams:
    size_bytes: int = 8 * 1024 * 1024
    chunk_size: int = 64 * 1024
    chunk_delay_ms: int = 15
    retention_bytes: int = 1024 * 1024
    retention_memory_bytes: int = 512 * 1024
    backfill_bytes: int = 2 * 1024 * 1024
    auto_switch_on_pause: bool = False
    switch_version: str = "v2"
    pause_fraction: float = 0.75
    verify_blocks: bool = False
    corrupt_block_index: Optional[int] = None

    @classmethod
    def from_payload(cls, payload: dict[str, Any]) -> "DrillParams":
        def as_int(name: str, default: int, low: int, high: int) -> int:
            raw = payload.get(name, default)
            try:
                value = int(raw)
            except (TypeError, ValueError) as exc:
                raise ValueError(f"{name} must be an integer") from exc
            if value < low or value > high:
                raise ValueError(f"{name} must be between {low} and {high}")
            return value

        size = as_int("size_bytes", cls.size_bytes, 1024, 128 * 1024 * 1024)
        chunk_size = as_int("chunk_size", cls.chunk_size, 1024, 4 * 1024 * 1024)
        delay = as_int("chunk_delay_ms", cls.chunk_delay_ms, 0, 2000)
        retention = as_int(
            "retention_bytes", cls.retention_bytes, 0, 128 * 1024 * 1024
        )
        memory = as_int(
            "retention_memory_bytes",
            min(cls.retention_memory_bytes, retention),
            0,
            128 * 1024 * 1024,
        )
        if memory > retention:
            raise ValueError("retention_memory_bytes cannot exceed retention_bytes")
        backfill = as_int(
            "backfill_bytes", cls.backfill_bytes, 0, 128 * 1024 * 1024
        )
        pause_fraction = float(payload.get("pause_fraction", cls.pause_fraction))
        if not 0.0 < pause_fraction < 1.0:
            raise ValueError("pause_fraction must be between 0 and 1")
        switch_version = str(payload.get("switch_version", cls.switch_version))
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,32}", switch_version):
            raise ValueError("switch_version is invalid")

        verify_blocks = bool(payload.get("verify_blocks", cls.verify_blocks))
        raw_block = payload.get("corrupt_block_index")
        corrupt_block_index: Optional[int] = None
        if raw_block is not None:
            try:
                corrupt_block_index = int(raw_block)
            except (TypeError, ValueError) as exc:
                raise ValueError("corrupt_block_index must be an integer") from exc
            count = block_count(size)
            if not 0 <= corrupt_block_index < count:
                raise ValueError(
                    f"corrupt_block_index must be between 0 and {count - 1}"
                )
            # Damaging a block only makes sense when the blocks are checked.
            verify_blocks = True

        return cls(
            size_bytes=size,
            chunk_size=chunk_size,
            chunk_delay_ms=delay,
            retention_bytes=retention,
            retention_memory_bytes=memory,
            backfill_bytes=backfill,
            auto_switch_on_pause=bool(payload.get("auto_switch_on_pause", False)),
            switch_version=switch_version,
            pause_fraction=pause_fraction,
            verify_blocks=verify_blocks,
            corrupt_block_index=corrupt_block_index,
        )

    def public(self) -> dict[str, Any]:
        return {
            "size_bytes": self.size_bytes,
            "chunk_size": self.chunk_size,
            "chunk_delay_ms": self.chunk_delay_ms,
            "retention_bytes": self.retention_bytes,
            "retention_memory_bytes": self.retention_memory_bytes,
            "backfill_bytes": self.backfill_bytes,
            "auto_switch_on_pause": self.auto_switch_on_pause,
            "switch_version": self.switch_version,
            "pause_fraction": self.pause_fraction,
            "verify_blocks": self.verify_blocks,
            "corrupt_block_index": self.corrupt_block_index,
            "block_bytes": BLOCK_BYTES,
        }


@dataclass
class HashingSink:
    name: str
    received_bytes: int = 0
    _hasher: Any = field(default_factory=hashlib.sha256)

    def feed(self, data: bytes) -> None:
        if data:
            self._hasher.update(data)
            self.received_bytes += len(data)

    def digest(self) -> str:
        return self._hasher.hexdigest()


class BlockVerifier:
    """Incremental 64 KiB SHA-256 checks against the main response's version.

    Digests come from the origin's raw manifest, fetched lazily in batches of
    ``DIGEST_BATCH_BLOCKS``.  Every manifest request names the strong ETag of
    the main download, so a mid-run version swap cannot slip new digests in.
    A failed manifest fetch makes the block *unverifiable*: the drill stops
    rather than letting unverified bytes through.
    """

    def __init__(
        self,
        origin_base: str,
        etag: str,
        expected_sha256: str,
        total_bytes: int,
    ) -> None:
        self.origin_base = origin_base.rstrip("/")
        self.etag = etag
        self.expected_sha256 = expected_sha256
        self.total_bytes = total_bytes
        self.total_blocks = block_count(total_bytes)
        self.manifest_bytes = self.total_blocks * DIGEST_BYTES
        self._digests: dict[int, bytes] = {}
        self._loaded_batches: set[int] = set()
        self.status = "in_progress"
        self.error: Optional[str] = None
        self.failed: Optional[dict[str, Any]] = None
        self.verified_blocks = 0
        self.verified_bytes = 0
        self._verified: set[int] = set()
        self.manifest_requests = 0
        self.manifest_bytes_received = 0
        self.manifest_response_etag: Optional[str] = None
        self.manifest_etag_verified = False

    def _fail(self, index: int, length: int, reason: str, kind: str) -> None:
        info = block_info(index, self.total_bytes)
        self.failed = {
            **info,
            "length": length,
            "reason": reason,
            "kind": kind,
        }
        self.status = "failed" if kind == "digest_mismatch" else "unverifiable"
        self.error = reason

    def fail_unverifiable(self, reason: str, index: int = 0) -> None:
        self._fail(index, 0, f"无法校验：{reason}", "digest_unavailable")

    async def _load_batch(self, index: int) -> bool:
        batch = index // DIGEST_BATCH_BLOCKS
        if batch in self._loaded_batches:
            return True
        first_block = batch * DIGEST_BATCH_BLOCKS
        last_block = min(self.total_blocks, first_block + DIGEST_BATCH_BLOCKS) - 1
        first_byte = first_block * DIGEST_BYTES
        last_byte = (last_block + 1) * DIGEST_BYTES - 1
        expected = last_byte - first_byte + 1
        headers = {
            "Range": f"bytes={first_byte}-{last_byte}",
            "If-Range": self.etag,
        }
        params = {"etag": self.etag}
        timeout = httpx.Timeout(connect=10.0, read=30.0, write=30.0, pool=10.0)
        self.manifest_requests += 1
        try:
            async with httpx.AsyncClient(timeout=timeout) as client:
                resp = await client.get(
                    self.origin_base + "/origin/manifest",
                    headers=headers,
                    params=params,
                )
                body = resp.content
        except Exception as exc:  # pragma: no cover - network defensive
            self._fail(
                first_block,
                0,
                f"无法获取块摘要：{type(exc).__name__}: {exc}",
                "digest_unavailable",
            )
            return False

        self.manifest_bytes_received += len(body)
        self.manifest_response_etag = resp.headers.get("etag")
        etag_ok = bool(
            self.manifest_response_etag
            and STRONG_ETAG_RE.match(self.manifest_response_etag)
            and self.manifest_response_etag == self.etag
        )
        self.manifest_etag_verified = etag_ok
        content_range = resp.headers.get("content-range", "")
        match = CONTENT_RANGE_RE.match(content_range)
        range_ok = bool(
            match
            and int(match.group(1)) == first_byte
            and int(match.group(2)) == last_byte
            and int(match.group(3)) == self.manifest_bytes
        )
        sha_header = resp.headers.get("x-content-sha256")
        sha_ok = sha_header == self.expected_sha256

        reason = None
        if resp.status_code != 206:
            reason = f"块摘要请求未返回 206（实际 {resp.status_code}）"
        elif not etag_ok:
            reason = "块摘要响应的 ETag 不是主下载的强 ETag"
        elif not range_ok:
            reason = f"块摘要响应区间不符：{content_range!r}"
        elif not sha_ok:
            reason = "块摘要响应的版本摘要与主下载版本不符"
        elif len(body) != expected:
            reason = f"块摘要数据长度不符：收到 {len(body)}，期望 {expected}"
        if reason is not None:
            self._fail(first_block, 0, f"无法校验：{reason}", "digest_unavailable")
            return False

        for offset in range(0, len(body), DIGEST_BYTES):
            self._digests[first_block + offset // DIGEST_BYTES] = body[
                offset : offset + DIGEST_BYTES
            ]
        self._loaded_batches.add(batch)
        return True

    async def verify(self, index: int, data: bytes) -> bool:
        """Check ``data`` against block ``index``'s digest.

        Each block is counted once in ``verified_blocks``/``verified_bytes``,
        so the reported figures are about body bytes, not hash attempts.
        """
        if not await self._load_batch(index):
            return False
        expected = self._digests.get(index)
        if expected is None:
            self._fail(
                index,
                len(data),
                f"无法校验：缺少第 {index} 块的摘要",
                "digest_unavailable",
            )
            return False
        actual = hashlib.sha256(data).digest()
        if actual != expected:
            self._fail(
                index,
                len(data),
                f"块 {index} 的 SHA-256 与源站摘要不符"
                f"（期望 {expected.hex()[:16]}…，实际 {actual.hex()[:16]}…）",
                "digest_mismatch",
            )
            return False
        if index not in self._verified:
            self._verified.add(index)
            self.verified_blocks += 1
            self.verified_bytes += len(data)
        return True

    def finish(self) -> None:
        if self.status == "in_progress":
            self.status = "ok"

    def snapshot(self) -> dict[str, Any]:
        return {
            "enabled": True,
            "algorithm": "sha256",
            "block_bytes": BLOCK_BYTES,
            "total_blocks": self.total_blocks,
            "verified_blocks": self.verified_blocks,
            "verified_bytes": self.verified_bytes,
            "status": self.status,
            "error": self.error,
            "failed_block": dict(self.failed) if self.failed else None,
            "manifest": {
                "bytes_total": self.manifest_bytes,
                "bytes_received": self.manifest_bytes_received,
                "requests": self.manifest_requests,
                "batch_bytes": DIGEST_BATCH_BYTES,
                "etag": self.manifest_response_etag,
                "etag_verified": self.manifest_etag_verified,
            },
        }


class DrillRun:
    def __init__(self, params: DrillParams, origin_base: str) -> None:
        self.run_id = uuid.uuid4().hex[:12]
        self.params = params
        self.origin_base = origin_base.rstrip("/")
        self.status = STATUS_RUNNING
        self.phase = PHASE_MAIN
        self.error: Optional[str] = None
        self.started_monotonic = time.monotonic()
        self.finished_monotonic: Optional[float] = None
        self.started_at = _now_iso()
        self.finished_at: Optional[str] = None
        self.events: list[dict[str, str]] = []
        self._task: Optional[asyncio.Task] = None

        self.total_bytes = 0
        self.main_etag: Optional[str] = None
        self.main_etag_strong = False
        self.expected_sha256: Optional[str] = None
        self.main_bytes_streamed = 0
        self.main_complete = False
        self.main_failed = False
        self.stopped_early = False
        self.stop_reason: Optional[str] = None
        self.stop_reason_kind: Optional[str] = None
        self.stopped_at_bytes: Optional[int] = None
        self._delivered_bytes = 0
        self._pending = bytearray()
        self.main_blocks_delivered = 0
        self._block_prefix = b""
        self.verifier: Optional[BlockVerifier] = None

        self.fast = HashingSink("fast")
        self.slow = HashingSink("slow")
        self.fast_complete = False

        self.pause_threshold = 0
        self.slow_paused = False
        self.slow_paused_at: Optional[int] = None
        self.slow_resumed = False
        self.retention = RetentionBuffer(
            params.retention_bytes, params.retention_memory_bytes
        )

        self.backfill = {
            "attempted": False,
            "quota_bytes": params.backfill_bytes,
            "used_bytes": 0,
            "requested_start": None,
            "requested_end": None,
            "received_bytes": 0,
            "status": "not_needed",
            "etag_verified": False,
            "range_verified": False,
            "rejected_reason": None,
        }
        self.origin_switch: dict[str, Any] = {"triggered": False, "source": None}

    # ------------------------------------------------------------------ utils
    def log(self, kind: str, message: str) -> None:
        self.events.append({"at": _now_iso(), "kind": kind, "message": message})
        if len(self.events) > 200:
            del self.events[: len(self.events) - 200]

    def _check_quota(self) -> dict[str, Any]:
        """Expected coverage of the tail once the slow route pauses."""
        tail = max(0, self.total_bytes - (self.slow_paused_at or 0))
        retained = min(tail, self.params.retention_bytes)
        refetch = max(0, tail - retained)
        return {
            "tail_bytes": tail,
            "retained_at_most": retained,
            "refetch_needed_bytes": refetch,
            "retention_quota_bytes": self.params.retention_bytes,
            "backfill_quota_bytes": self.params.backfill_bytes,
            "combined_quota_bytes": self.params.retention_bytes
            + self.params.backfill_bytes,
            "combined_covers_tail": tail
            <= self.params.retention_bytes + self.params.backfill_bytes,
        }

    # -------------------------------------------------------------- lifecycle
    def start(self) -> None:
        self._task = asyncio.create_task(self._run(), name=f"drill-{self.run_id}")

    async def cancel(self) -> None:
        if self._task and not self._task.done():
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
        self.retention.close()

    async def _origin_post(self, path: str, params: dict[str, Any] | None = None) -> dict:
        async with httpx.AsyncClient(timeout=httpx.Timeout(10.0)) as client:
            resp = await client.post(self.origin_base + path, params=params)
            resp.raise_for_status()
            return resp.json()

    async def _auto_switch(self) -> None:
        try:
            self.origin_switch = {"triggered": True, "source": "auto_on_pause"}
            result = await self._origin_post(
                "/origin/switch", {"version": self.params.switch_version}
            )
            self.origin_switch.update(
                {
                    "from": result.get("from"),
                    "to": result.get("to"),
                    "changed": result.get("changed"),
                    "at": result.get("at"),
                }
            )
            self.log(
                "origin",
                f"源站已在慢端暂停时切换到 {result.get('to')}（等长新版，"
                f"主下载继续使用 {result.get('from')}）",
            )
        except Exception as exc:  # pragma: no cover - best effort
            self.origin_switch["error"] = str(exc)
            self.log("error", f"自动切换源站失败：{exc}")

    async def switch_origin(self, version: str, source: str) -> dict[str, Any]:
        result = await self._origin_post("/origin/switch", {"version": version})
        self.origin_switch = {
            "triggered": True,
            "source": source,
            "from": result.get("from"),
            "to": result.get("to"),
            "changed": result.get("changed"),
            "at": result.get("at"),
        }
        self.log(
            "origin",
            f"源站切换请求（{source}）：{result.get('from')} -> {result.get('to')}",
        )
        return result

    async def _run(self) -> None:
        try:
            try:
                await self._origin_post(
                    "/origin/reset", {"size_bytes": self.params.size_bytes}
                )
                if self.params.corrupt_block_index is not None:
                    await self._origin_post(
                        "/origin/corrupt",
                        {"block_index": self.params.corrupt_block_index},
                    )
                    self.log(
                        "origin",
                        f"源站按请求只损坏第 {self.params.corrupt_block_index} 块"
                        f"（{BLOCK_BYTES} 字节一块），块摘要仍取自原正文",
                    )
            except Exception as exc:  # pragma: no cover - setup defensive
                self._stop(
                    "origin_setup_failed",
                    f"源站准备失败：{type(exc).__name__}: {exc}",
                )
                return
            self.log("start", f"演练 {self.run_id} 启动，先重置源站")
            await self._main_download()
            if self.stopped_early:
                return
            self.fast_complete = True
            self.log("fast", f"快端收齐 {self.fast.received_bytes} 字节")
            if not self.slow_paused and self.total_bytes:
                # Defensive: normally the pause threshold is well below the
                # end, but keep semantics even for tiny layers.
                self._enter_pause(self.total_bytes)
            self.phase = PHASE_RESUME
            await self._resume_slow()
            if self.stopped_early:
                return
            self.status = STATUS_DONE
            self.phase = PHASE_DONE
            outcome = self._outcome()
            self.log("done", f"演练结束，结果：{outcome}")
        except asyncio.CancelledError:
            self.status = STATUS_ERROR
            self.error = "run cancelled"
            raise
        except Exception as exc:
            if self.stopped_early:
                # The main download raised to abort the HTTP stream after a
                # block failure; that is an expected stop, not an error.
                self.status = STATUS_DONE
            else:
                self.status = STATUS_ERROR
                self.error = f"{type(exc).__name__}: {exc}"
                self.log("error", self.error)
        finally:
            self.finished_at = _now_iso()
            if self.finished_monotonic is None:
                self.finished_monotonic = time.monotonic()
            self.retention.close()
            if self.status == STATUS_RUNNING:
                self.status = STATUS_DONE
                if self.stopped_early:
                    self.phase = PHASE_BLOCK_FAILED
                else:
                    self.phase = PHASE_DONE

    def _stop(self, kind: str, reason: str) -> None:
        """Stop the whole transfer: no more bytes reach either route."""
        if self.stopped_early:
            return
        self.stopped_early = True
        self.stop_reason_kind = kind
        self.stop_reason = reason
        self.stopped_at_bytes = self._delivered_bytes
        self.main_failed = True
        self.phase = PHASE_BLOCK_FAILED
        self.log("stop", f"校验失败，立即停止传输（已交付 {self._delivered_bytes} 字节）：{reason}")

    # --------------------------------------------------------------- transfer
    async def _main_download(self) -> None:
        timeout = httpx.Timeout(connect=10.0, read=60.0, write=60.0, pool=10.0)
        async with httpx.AsyncClient(timeout=timeout) as client:
            async with client.stream(
                "GET", self.origin_base + "/origin/layer"
            ) as resp:
                if resp.status_code != 200:
                    raise RuntimeError(f"main download returned {resp.status_code}")
                etag = resp.headers.get("etag")
                sha = resp.headers.get("x-content-sha256")
                length = resp.headers.get("content-length")
                if etag is None or sha is None or length is None:
                    raise RuntimeError("main response missing ETag/SHA-256/Length")
                self.main_etag = etag
                self.main_etag_strong = bool(STRONG_ETAG_RE.match(etag))
                if not self.main_etag_strong:
                    raise RuntimeError(f"origin ETag is not strong: {etag!r}")
                self.expected_sha256 = sha
                self.total_bytes = int(length)
                self.pause_threshold = max(
                    1, math.ceil(self.total_bytes * self.params.pause_fraction)
                )
                if self.params.verify_blocks:
                    # Pause on a block boundary so the slow route's prefix and
                    # any backfilled tail always form whole checkable blocks.
                    self.pause_threshold = max(
                        BLOCK_BYTES,
                        (self.pause_threshold // BLOCK_BYTES) * BLOCK_BYTES,
                    )
                    self.pause_threshold = min(
                        self.pause_threshold, self.total_bytes
                    )
                self.log(
                    "main",
                    f"唯一主下载已建立：{self.total_bytes} 字节，强 ETag {etag}",
                )
                if self.params.verify_blocks:
                    if self.verifier is None:
                        self.verifier = BlockVerifier(
                            self.origin_base, etag, sha, self.total_bytes
                        )
                        self.log(
                            "verify",
                            f"逐块校验已开启：{self.verifier.total_blocks} 块 × "
                            f"{BLOCK_BYTES} 字节，末块按实长核对",
                        )
                    elif (
                        self.verifier.etag != etag
                        or self.verifier.expected_sha256 != sha
                        or self.verifier.total_bytes != self.total_bytes
                    ):
                        reason = (
                            "块摘要清单与主下载版本不符"
                            f"（清单 {self.verifier.etag}，主下载 {etag}）"
                        )
                        self.verifier.fail_unverifiable(reason)
                        self._stop("digest_unavailable", reason)
                        return

                async for chunk in resp.aiter_bytes(self.params.chunk_size):
                    if not chunk:
                        continue
                    await self._ingest(chunk)
                    if self.stopped_early:
                        # Leaving the ``async with`` closes the response, so
                        # the origin stops sending and nothing else reaches
                        # the routes or the retention buffer.
                        return
                    if self.params.chunk_delay_ms:
                        await asyncio.sleep(self.params.chunk_delay_ms / 1000.0)
                    else:
                        await asyncio.sleep(0)
                if self.verifier is not None:
                    await self._finish_remaining_blocks()
                if self.stopped_early:
                    return
                self.main_complete = True
                self.log(
                    "main",
                    f"主下载结束，共 {self.main_bytes_streamed} 字节"
                    f"（快端同步收齐）",
                )

    async def _ingest(self, chunk: bytes) -> None:
        """Verify whole blocks, then fan the verified bytes out.

        Only complete blocks are forwarded while checks run, so a bad block
        never reaches a route and the partial good prefix of that block stays
        with the gateway (neither route nor retention sees it).
        """
        self.main_bytes_streamed += len(chunk)
        if self.verifier is None:
            await self._deliver(chunk)
            return
        self._pending += chunk
        index = 0
        while len(self._pending) >= BLOCK_BYTES:
            block = bytes(self._pending[:BLOCK_BYTES])
            del self._pending[:BLOCK_BYTES]
            index = self.main_blocks_delivered
            if not await self.verifier.verify(index, block):
                # The bad block and everything after it is dropped.
                info = block_info(index, self.total_bytes)
                dropped = len(block) + len(self._pending)
                self._pending.clear()
                self._stop(
                    "block_invalid",
                    f"{self.verifier.error}；坏块 {info['start']}-{info['end']}"
                    f"（{len(block)} 字节）及后文 {dropped} 字节均未进入两路或"
                    "暂存，慢端也不再补段",
                )
                return
            self.main_blocks_delivered += 1
            if await self._deliver(block):
                return

    async def _finish_remaining_blocks(self) -> None:
        assert self.verifier is not None
        if self._pending:
            block = bytes(self._pending)
            self._pending.clear()
            index = self.main_blocks_delivered
            if not await self.verifier.verify(index, block):
                info = block_info(index, self.total_bytes)
                self._stop(
                    "block_invalid",
                    f"{self.verifier.error}；末块 {info['start']}-{info['end']}"
                    f"（{len(block)} 字节）未进入两路或暂存",
                )
                return
            self.main_blocks_delivered += 1
            await self._deliver(block)
        self.verifier.finish()

    async def _deliver(self, data: bytes) -> bool:
        """Hand verified bytes to the normal fan-out / retention path.

        Returns True when the run stopped because the pause triggered an
        origin swap that failed; the caller then aborts the download.
        """
        if not data:
            return self.stopped_early
        self._delivered_bytes += len(data)
        paused_now = self._fan_out(data)
        if (
            paused_now
            and self.params.auto_switch_on_pause
            and not self.origin_switch.get("triggered")
        ):
            # The main response was snapshotted by the origin when the stream
            # began, so swapping now keeps the download on the original bytes.
            await self._auto_switch()
        return self.stopped_early

    def _fan_out(self, chunk: bytes) -> bool:
        """Feed both routes; return True when the slow route just paused."""
        self.fast.feed(chunk)
        if not self.slow_paused:
            room = self.pause_threshold - self.slow.received_bytes
            if room >= len(chunk):
                self.slow.feed(chunk)
                return False
            if room > 0:
                self.slow.feed(chunk[:room])
            self._enter_pause(self.slow.received_bytes)
            self.retention.append(chunk[room:])
            return True
        self.retention.append(chunk)
        return False

    def _enter_pause(self, at_bytes: int) -> None:
        if self.slow_paused:
            return
        self.slow_paused = True
        self.slow_paused_at = at_bytes
        self.phase = PHASE_PAUSED
        self.log(
            "slow",
            f"慢端在 {at_bytes}/{self.total_bytes} 字节处暂停；"
            "网关开始为其留存正文",
        )

    async def _resume_slow(self) -> None:
        self.slow_resumed = True
        self.log(
            "slow",
            f"快端已收齐，慢端续传：先读网关留存 "
            f"{self.retention.used_bytes} 字节",
        )
        if self.verifier is None:
            while self.retention.used_bytes > 0:
                data = self.retention.read(self.params.chunk_size)
                if not data:
                    break
                self.slow.feed(data)
                await asyncio.sleep(0)
        else:
            # Checked mode: only whole blocks are released.  A trailing
            # partial block is kept as the block prefix, so the backfill can
            # complete it on a block boundary and check it in one piece; the
            # prefix is never delivered twice.
            prefix = bytearray()
            while self.retention.used_bytes > 0:
                data = self.retention.read(self.params.chunk_size)
                if not data:
                    break
                prefix += data
                prefix = bytearray(
                    await self._release_whole_blocks(prefix)
                )
                await asyncio.sleep(0)
            self._block_prefix = bytes(prefix)
        missing = self.total_bytes - self.slow.received_bytes
        if missing <= 0:
            self.backfill["status"] = "not_needed"
            return
        self.phase = PHASE_BACKFILL
        await self._backfill(missing)

    def _block_length(self, index: int) -> int:
        """Bytes in block ``index``: 64 KiB, except a shorter real last block."""
        return min(BLOCK_BYTES, self.total_bytes - index * BLOCK_BYTES)

    async def _release_whole_blocks(self, pending: bytearray) -> bytearray:
        """Verify and release every complete block from ``pending``.

        Only used in checked mode, after the main download is done.  Returns
        the unverified bytes left over (a partial block prefix).  A failing
        block stops the run.
        """
        assert self.verifier is not None
        while pending and not self.stopped_early:
            index = self.slow.received_bytes // BLOCK_BYTES
            need = self._block_length(index)
            if len(pending) < need:
                break
            block = bytes(pending[:need])
            del pending[:need]
            if not await self.verifier.verify(index, block):
                binfo = block_info(index, self.total_bytes)
                self._stop(
                    "block_invalid",
                    f"{self.verifier.error}；坏块 {binfo['start']}-{binfo['end']} "
                    "及后文未进入两路或暂存，慢端也不再补段",
                )
                break
            self.slow.feed(block)
        return pending

    async def _backfill(self, missing: int) -> None:
        info = self.backfill
        info["attempted"] = True
        quota_left = self.params.backfill_bytes - info["used_bytes"]
        affordable = min(missing, max(0, quota_left))
        if affordable <= 0:
            info["status"] = "quota_exhausted"
            info["rejected_reason"] = "backfill quota is zero"
            self.log(
                "backfill",
                f"补段额度不足：还缺 {missing} 字节，额度余量 {max(0, quota_left)} 字节",
            )
            return
        start = self.slow.received_bytes
        wanted_end = start + affordable - 1
        fetch_start = start
        fetch_end = wanted_end
        prefix = b""
        if self.verifier is not None:
            # Checked mode: ``start`` is on a 64 KiB boundary, so fetching
            # whole blocks keeps every checked slice a whole block.  The
            # retained tail of the block starting at ``start`` (if any) is
            # the block prefix; it is prepended when checking that block and
            # only the still-missing tail is fetched from the origin.
            prefix = self._block_prefix
            fetch_start = start + len(prefix)
            if max(0, quota_left) >= missing:
                # Enough quota to finish: fetch all the way to the real end,
                # which may leave a short final block (checked by real length).
                fetch_end = self.total_bytes - 1
            else:
                # Otherwise stop on a whole-block boundary; a partial block
                # cannot be checked against its digest.
                whole = (max(0, quota_left) // BLOCK_BYTES) * BLOCK_BYTES
                fetch_end = start + whole - 1
                if fetch_end < fetch_start:
                    info["status"] = "quota_exhausted"
                    info["rejected_reason"] = (
                        "回源额度不足以补齐一个整块，无法按块校验"
                        f"（余 {max(0, quota_left)} 字节，块大小 {BLOCK_BYTES}）"
                    )
                    self.log("backfill", info["rejected_reason"])
                    return
            affordable = fetch_end - start + 1
            info["prefix_reused_bytes"] = len(prefix)
        info["requested_start"] = start
        info["requested_end"] = wanted_end
        info["fetch_start"] = fetch_start
        info["fetch_end"] = fetch_end
        headers = {
            "Range": f"bytes={fetch_start}-{fetch_end}",
            "If-Range": self.main_etag or "",
        }
        self.log(
            "backfill",
            f"向源站补段 bytes={fetch_start}-{fetch_end}"
            f"（慢端需 {start}-{wanted_end}），If-Range={self.main_etag}",
        )
        timeout = httpx.Timeout(connect=10.0, read=60.0, write=60.0, pool=10.0)
        async with httpx.AsyncClient(timeout=timeout) as client:
            async with client.stream(
                "GET", self.origin_base + "/origin/layer", headers=headers
            ) as resp:
                resp_etag = resp.headers.get("etag")
                info["response_status"] = resp.status_code
                info["response_etag"] = resp_etag
                info["etag_verified"] = bool(
                    resp_etag
                    and STRONG_ETAG_RE.match(resp_etag)
                    and resp_etag == self.main_etag
                )
                content_range = resp.headers.get("content-range", "")
                match = CONTENT_RANGE_RE.match(content_range)
                info["response_content_range"] = content_range or None
                info["range_verified"] = bool(
                    match
                    and int(match.group(1)) == fetch_start
                    and int(match.group(2)) == fetch_end
                    and int(match.group(3)) == self.total_bytes
                )
                resp_sha = resp.headers.get("x-content-sha256")
                sha_verified = resp_sha == self.expected_sha256

                info["response_bytes"] = fetch_end - fetch_start + 1
                reason = None
                if resp.status_code != 206:
                    reason = (
                        f"源站未返回 206（实际 {resp.status_code}），"
                        "If-Range 已失效，补段被拒绝"
                    )
                elif not resp_etag or not STRONG_ETAG_RE.match(resp_etag):
                    reason = "补段 ETag 不是强校验器"
                elif not info["etag_verified"]:
                    reason = "补段 ETag 不是主下载的强 ETag"
                elif not info["range_verified"]:
                    reason = f"补段字节区间不符：{content_range!r}"
                elif not sha_verified:
                    reason = "补段内容摘要与主下载版本不符"
                if reason:
                    info["status"] = "rejected"
                    info["rejected_reason"] = reason
                    self.log("backfill", reason)
                    return

                received = 0  # bytes taken from the response
                released = 0  # bytes handed to the slow route
                # ``pending`` starts with the retained block prefix at layer
                # offset ``start``, so the next block boundary follows it.
                cursor = start
                pending = bytearray(prefix)
                try:
                    async for chunk in resp.aiter_bytes(self.params.chunk_size):
                        if not chunk:
                            continue
                        room = (fetch_end - fetch_start + 1) - received
                        if room <= 0:
                            break
                        take = chunk[:room]
                        received += len(take)
                        if self.verifier is None:
                            info["received_bytes"] = received
                            await self._feed_backfill(take, info)
                            released = received
                        else:
                            # Hold bytes until the block they finish is whole,
                            # check it, then release it to the slow route.
                            pending += take
                            while pending and not self.stopped_early:
                                index = cursor // BLOCK_BYTES
                                need = self._block_length(index)
                                if len(pending) < need:
                                    break
                                block = bytes(pending[:need])
                                del pending[:need]
                                block_start = cursor
                                cursor += need
                                if not await self.verifier.verify(index, block):
                                    binfo = block_info(index, self.total_bytes)
                                    self._stop(
                                        "block_invalid",
                                        f"补段{self.verifier.error}；坏块 "
                                        f"{binfo['start']}-{binfo['end']} "
                                        "及后文未进入慢端，慢端不再补段",
                                    )
                                    break
                                # Only the part the slow route lacks is sent
                                # on; the prefix was already delivered there.
                                usable_from = max(0, start - block_start)
                                if usable_from < need:
                                    part = block[usable_from:]
                                    await self._feed_backfill(part, info)
                                    released += len(part)
                                    if released >= affordable:
                                        break
                            if self.stopped_early:
                                break
                        if released >= affordable:
                            break
                        if self.params.chunk_delay_ms:
                            await asyncio.sleep(self.params.chunk_delay_ms / 1000.0)
                        else:
                            await asyncio.sleep(0)
                finally:
                    if self.stopped_early:
                        return
                    if released >= affordable:
                        info["status"] = "accepted"
                        self.log(
                            "backfill",
                            f"补段校验通过，慢端收到 {released} 字节",
                        )
                    else:
                        info["status"] = "short"
                        info["rejected_reason"] = (
                            f"补段正文只收到 {released}/{affordable} 字节"
                        )
                        self.log("backfill", info["rejected_reason"])

    async def _feed_backfill(self, data: bytes, info: dict[str, Any]) -> None:
        self.slow.feed(data)
        info["received_bytes"] = info["received_bytes"] + len(data)
        info["used_bytes"] += len(data)

    # ---------------------------------------------------------------- results
    def missing_segments(self) -> list[dict[str, int]]:
        return describe_segments(self.slow.received_bytes, self.total_bytes - 1)

    def _verification(self, sink: HashingSink) -> dict[str, Any]:
        actual = sink.digest()
        if self.stopped_early and sink.received_bytes < self.total_bytes:
            # Checks were cut short on purpose; "incomplete" would suggest a
            # quota shortfall rather than a rejected block.
            result = "stopped"
        elif not self.expected_sha256:
            result = "pending"
        elif sink.received_bytes < self.total_bytes:
            result = "incomplete"
        elif actual == self.expected_sha256:
            result = "match"
        else:
            result = "mismatch"
        return {
            "algorithm": "sha256",
            "expected": self.expected_sha256,
            "actual": actual if self.expected_sha256 else None,
            "result": result,
        }

    def _outcome(self) -> str:
        if self.stopped_early:
            return "block_failed"
        if self.total_bytes <= 0:
            return "pending"
        if (
            self.fast.received_bytes == self.total_bytes
            and self.slow.received_bytes == self.total_bytes
        ):
            return "both_complete"
        return "slow_missing"

    def snapshot(self) -> dict[str, Any]:
        fast_ok = (
            self.fast.received_bytes == self.total_bytes
            and self.total_bytes > 0
            and not self.stopped_early
        )
        missing = self.missing_segments()
        missing_bytes = sum(s["length"] for s in missing)
        elapsed_ms = int(
            ((self.finished_monotonic or time.monotonic()) - self.started_monotonic)
            * 1000
        )
        return {
            "run_id": self.run_id,
            "status": self.status,
            "phase": self.phase,
            "error": self.error,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "elapsed_ms": elapsed_ms,
            "params": self.params.public(),
            "total_bytes": self.total_bytes,
            "outcome": self._outcome()
            if self.status == STATUS_DONE
            else "pending",
            "main": {
                "request_count": 1 if self.main_etag else 0,
                "etag": self.main_etag,
                "etag_strong": self.main_etag_strong,
                "expected_sha256": self.expected_sha256,
                "bytes_streamed": self.main_bytes_streamed,
                "bytes_delivered": self._delivered_bytes,
                "complete": self.main_complete,
                "failed": self.main_failed,
            },
            "stop": {
                "stopped": self.stopped_early,
                "reason_kind": self.stop_reason_kind,
                "reason": self.stop_reason,
                "at_bytes": self.stopped_at_bytes,
            },
            "verify": self.verifier.snapshot()
            if self.verifier is not None
            else {"enabled": False, "block_bytes": BLOCK_BYTES},
            "verification_overhead": {
                # Extra traffic per-block checking adds: the digest manifest
                # (32 bytes per block, fetched in 4 KiB batches) and the digest
                # requests themselves.  Body bytes are never re-downloaded
                # just to check them: a backfilled block reuses the prefix the
                # gateway already retained.
                "manifest_bytes": self.verifier.manifest_bytes_received
                if self.verifier is not None
                else 0,
                "manifest_requests": self.verifier.manifest_requests
                if self.verifier is not None
                else 0,
                "prefix_reused_bytes": (self.backfill.get("prefix_reused_bytes") or 0)
                if self.verifier is not None
                else 0,
                "total_bytes": self.verifier.manifest_bytes_received
                if self.verifier is not None
                else 0,
                "requests": self.verifier.manifest_requests
                if self.verifier is not None
                else 0,
            },
            "fast": {
                "received_bytes": self.fast.received_bytes,
                "complete": fast_ok,
                "verification": self._verification(self.fast),
            },
            "slow": {
                "received_bytes": self.slow.received_bytes,
                "paused": self.slow_paused,
                "paused_at_bytes": self.slow_paused_at,
                "resumed": self.slow_resumed,
                "pause_threshold_bytes": self.pause_threshold,
                "verification": self._verification(self.slow),
                "missing_segments": missing,
                "missing_bytes": missing_bytes,
                "backfill": dict(self.backfill),
            },
            "retention": self.retention.stats(),
            "quota_check": self._check_quota()
            if self.slow_paused_at is not None
            else None,
            "origin_switch": dict(self.origin_switch),
            "events": list(self.events),
        }


class DrillManager:
    def __init__(self) -> None:
        self.current: Optional[DrillRun] = None
        self._start_lock = asyncio.Lock()

    async def start(self, params: DrillParams, origin_base: str) -> DrillRun:
        async with self._start_lock:
            if self.current is not None and self.current.status == STATUS_RUNNING:
                await self.current.cancel()
            run = DrillRun(params, origin_base)
            self.current = run
            run.start()
            return run

    async def reset(self) -> None:
        async with self._start_lock:
            if self.current is not None and self.current.status == STATUS_RUNNING:
                await self.current.cancel()
            self.current = None

    def snapshot(self) -> dict[str, Any]:
        if self.current is None:
            return {
                "status": STATUS_IDLE,
                "phase": PHASE_IDLE,
                "outcome": "pending",
                "params": None,
            }
        return self.current.snapshot()
