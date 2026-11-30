"""Deterministic sample-file content and 64 KiB block helpers.

Samples are generated one 64 KiB block at a time so a block can be
reproduced (and verified) without materialising the whole file in memory:

* the baseline sample content is expanded from ``SHAKE-256(seed, block)``;
* a rewritten block ("改写块") is expanded from a different label, so a
  collector can change at most :data:`MAX_REWRITE_BLOCKS` blocks and still
  reproduce the exact target content from ``seed`` + ``size`` + block index.

Delta uploads use the same helpers: the server can regenerate the expected
target content of every unchanged block while streaming through the baseline
file, holding only a couple of blocks at a time.
"""

from __future__ import annotations

import hashlib
import os

BLOCK_SIZE = 64 * 1024  # 64 KiB, fixed for the delta drill
MAX_REWRITE_BLOCKS = 4


def block_count(size: int, block_size: int = BLOCK_SIZE) -> int:
    return (size + block_size - 1) // block_size


def block_length(size: int, index: int, block_size: int = BLOCK_SIZE) -> int:
    offset = index * block_size
    return max(0, min(block_size, size - offset))


def _expand(label: str, seed: int, index: int, length: int) -> bytes:
    return hashlib.shake_256(
        f"drill-{label}:{seed}:{index}:{length}".encode()
    ).digest(length)


def baseline_block(seed: int, size: int, index: int, block_size: int = BLOCK_SIZE) -> bytes:
    """Original (unmodified) sample block."""
    return _expand("sample", seed, index, block_length(size, index, block_size))


def rewrite_block(seed: int, size: int, index: int, block_size: int = BLOCK_SIZE) -> bytes:
    """Deterministic replacement content for a rewritten block."""
    return _expand("rewrite", seed, index, block_length(size, index, block_size))


def content_block(
    seed: int,
    size: int,
    index: int,
    rewrite_blocks: tuple[int, ...] | list[int] | set[int] = (),
    block_size: int = BLOCK_SIZE,
) -> bytes:
    """Block content of a sample that had ``rewrite_blocks`` rewritten."""
    if index in rewrite_blocks:
        return rewrite_block(seed, size, index, block_size)
    return baseline_block(seed, size, index, block_size)


def target_block(
    seed: int,
    size: int,
    index: int,
    rewrite_blocks: tuple[int, ...] | list[int] | set[int] = (),
    baseline_rewrite_blocks: tuple[int, ...] | list[int] | set[int] = (),
    block_size: int = BLOCK_SIZE,
) -> bytes:
    """Target content of a block for a delta drill.

    A delta target starts from the baseline's content (which is itself the
    sample with ``baseline_rewrite_blocks`` rewritten) and then rewrites the
    blocks requested by this drill.  This keeps delta-on-delta consistent.
    """
    if index in rewrite_blocks:
        return rewrite_block(seed, size, index, block_size)
    if index in baseline_rewrite_blocks:
        return rewrite_block(seed, size, index, block_size)
    return baseline_block(seed, size, index, block_size)


def validate_rewrite_blocks(
    rewrite_blocks: list[int] | tuple[int, ...],
    size: int,
    block_size: int = BLOCK_SIZE,
) -> list[int]:
    """Validate and normalise a rewrite-block selection.

    Raises :class:`ValueError` with a human readable message; callers turn it
    into a 4xx response.
    """
    indices = list(rewrite_blocks)
    if len(indices) > MAX_REWRITE_BLOCKS:
        raise ValueError(
            f"at most {MAX_REWRITE_BLOCKS} blocks may be rewritten, got {len(indices)}"
        )
    if len(set(indices)) != len(indices):
        raise ValueError("rewrite block indices must be distinct")
    n = block_count(size, block_size)
    for idx in indices:
        if not isinstance(idx, int) or idx < 0 or idx >= n:
            raise ValueError(
                f"rewrite block index {idx!r} outside 0..{max(n - 1, 0)} "
                f"(size={size}, block_size={block_size})"
            )
    return sorted(indices)


def generate_sample(
    seed: int | None,
    size: int,
    rewrite_blocks: tuple[int, ...] | list[int] = (),
    block_size: int = BLOCK_SIZE,
) -> bytes:
    """Build the complete sample body (used by the full-upload drill)."""
    if seed is None:
        data = bytearray(os.urandom(size))
        for idx in rewrite_blocks:
            length = block_length(size, idx, block_size)
            start = idx * block_size
            data[start : start + length] = os.urandom(length)
        return bytes(data)

    rewrite = set(rewrite_blocks)
    out = bytearray(size)
    for idx in range(block_count(size, block_size)):
        length = block_length(size, idx, block_size)
        start = idx * block_size
        out[start : start + length] = content_block(
            seed, size, idx, rewrite, block_size
        )
    return bytes(out)


def iter_target_blocks(
    seed: int,
    size: int,
    rewrite_blocks: tuple[int, ...] | list[int] = (),
    baseline_rewrite_blocks: tuple[int, ...] | list[int] = (),
    block_size: int = BLOCK_SIZE,
):
    """Yield ``(index, block)`` of a delta target.

    Only one block is alive at a time, so this also works for the largest
    allowed sample without holding the whole target.
    """
    rewrite = set(rewrite_blocks)
    baseline_rewrite = set(baseline_rewrite_blocks)
    for idx in range(block_count(size, block_size)):
        yield idx, target_block(
            seed, size, idx, rewrite, baseline_rewrite, block_size
        )


def target_block_hashes(
    seed: int,
    size: int,
    rewrite_blocks: tuple[int, ...] | list[int] = (),
    baseline_rewrite_blocks: tuple[int, ...] | list[int] = (),
    block_size: int = BLOCK_SIZE,
) -> list[str]:
    """SHA-256 of every target block, in order."""
    return [
        hashlib.sha256(block).hexdigest()
        for _, block in iter_target_blocks(
            seed, size, rewrite_blocks, baseline_rewrite_blocks, block_size
        )
    ]


def target_sha256(
    seed: int,
    size: int,
    rewrite_blocks: tuple[int, ...] | list[int] = (),
    baseline_rewrite_blocks: tuple[int, ...] | list[int] = (),
    block_size: int = BLOCK_SIZE,
) -> str:
    """SHA-256 of the whole delta target file."""
    sha = hashlib.sha256()
    for _, block in iter_target_blocks(
        seed, size, rewrite_blocks, baseline_rewrite_blocks, block_size
    ):
        sha.update(block)
    return sha.hexdigest()


def block_hashes(data: bytes, block_size: int = BLOCK_SIZE) -> list[str]:
    """SHA-256 of every block, in order."""
    return [
        hashlib.sha256(data[off : off + block_size]).hexdigest()
        for off in range(0, len(data), block_size)
    ]


def file_block_hashes(path: str, block_size: int = BLOCK_SIZE) -> list[str]:
    """SHA-256 of every block of a file, read in a streaming fashion."""
    hashes: list[str] = []
    with open(path, "rb") as f:
        while True:
            block = f.read(block_size)
            if not block:
                break
            hashes.append(hashlib.sha256(block).hexdigest())
    return hashes
