"""Shared constants for the gateway's per-block (64 KiB) verification.

The origin publishes a raw binary manifest: one SHA-256 digest (32 bytes) per
64 KiB block, in block order.  The last block is digested over its real length
when the layer size is not a multiple of 64 KiB.

The gateway fetches the manifest lazily in batches of 128 blocks (4 KiB).  That
keeps the extra verification traffic bounded: a 128 MiB layer has 2048 blocks,
so 16 range requests and 64 KiB of digest data are enough; a failure in the
very first block costs only the first 4 KiB batch.
"""

from __future__ import annotations

import hashlib

BLOCK_BYTES = 64 * 1024
DIGEST_BYTES = hashlib.sha256().digest_size
DIGEST_BATCH_BLOCKS = 128
DIGEST_BATCH_BYTES = DIGEST_BATCH_BLOCKS * DIGEST_BYTES


def block_count(total_bytes: int) -> int:
    if total_bytes <= 0:
        return 0
    return (total_bytes + BLOCK_BYTES - 1) // BLOCK_BYTES


def block_bounds(index: int, total_bytes: int) -> tuple[int, int]:
    """Inclusive ``(start, end)`` byte range of block ``index``."""
    start = index * BLOCK_BYTES
    end = min(start + BLOCK_BYTES, total_bytes) - 1
    return start, end


def block_info(index: int, total_bytes: int) -> dict:
    start, end = block_bounds(index, total_bytes)
    return {"index": index, "start": start, "end": end, "length": end - start + 1}


def build_digest_manifest(data: bytes) -> bytes:
    """Raw concatenated SHA-256 digests, always computed from ``data``."""
    out = bytearray()
    for offset in range(0, len(data), BLOCK_BYTES):
        out += hashlib.sha256(data[offset : offset + BLOCK_BYTES]).digest()
    return bytes(out)
