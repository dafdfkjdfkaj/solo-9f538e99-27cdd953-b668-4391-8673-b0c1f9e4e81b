"""Single-pass delta assembly with a hard-capped body cache.

:class:`DeltaAssembler` walks the baseline file exactly once.  For every
64 KiB block it:

1. reads the block from the baseline file (each block is read at most once);
2. compares what it actually read with the baseline's per-block SHA-256, so a
   bad read (a corrupted byte) is detected from the bytes on disk;
3. writes the target block into the new image: a rewritten block is generated
   from the target seed/size, every other block reuses the baseline content;
4. records rewritten blocks and bad baseline reads as repair blocks — the
   client must send exactly those.

:meth:`finalize` patches the client's repair blocks into the image, hashes
it, and only saves a new final file when the SHA-256 matches the client's
target digest.  On mismatch nothing is moved into the output directory and
the baseline file is never modified.

Memory policy: only the current baseline read and the target block being
assembled are held, so the body cache is bounded by
``len(raw) + len(content)`` (<= 128 KiB for 64 KiB blocks) and hard-capped at
:data:`BODY_CACHE_LIMIT`.  A whole-file buffer is never allocated.
"""

from __future__ import annotations

import hashlib
import os
import shutil
from dataclasses import dataclass

from . import sample
from .delta import BODY_CACHE_LIMIT, DeltaSession


class CacheLimitExceeded(RuntimeError):
    pass


class BaselineReadError(RuntimeError):
    pass


@dataclass
class AssemblyPass:
    """Outcome of the baseline walk (before repair blocks are patched in)."""

    assembled_bytes: int
    blocks_assembled: int
    repair_blocks: list[int]
    work_path: str
    baseline_bytes_read: int
    baseline_blocks_read: int
    corrupt_blocks: list[int]
    cache_peak: int


class DeltaAssembler:
    def __init__(
        self,
        baseline_path: str,
        size: int,
        seed: int,
        baseline_block_hashes: list[str],
        rewrite_blocks: list[int],
        bad_read_blocks: list[int],
        working_dir: str,
        baseline_rewrite_blocks: list[int] | None = None,
    ) -> None:
        self.baseline_path = baseline_path
        self.size = size
        self.seed = seed
        self.baseline_block_hashes = list(baseline_block_hashes)
        self.rewrite_blocks = set(rewrite_blocks)
        self.baseline_rewrite_blocks = set(baseline_rewrite_blocks or ())
        self.bad_read_blocks = set(bad_read_blocks)
        self.working_dir = working_dir
        self.block_size = sample.BLOCK_SIZE
        self.n_blocks = sample.block_count(size, self.block_size)

    def run(self, session: DeltaSession) -> AssemblyPass:
        os.makedirs(self.working_dir, exist_ok=True)
        work_path = os.path.join(self.working_dir, "assembling.bin")
        repair: set[int] = set()
        corrupt_seen: list[int] = []
        reads = [0] * self.n_blocks
        bytes_read = 0
        assembled = 0
        peak = 0

        with open(self.baseline_path, "rb", buffering=0) as src, open(
            work_path, "wb", buffering=0
        ) as out:
            for idx in range(self.n_blocks):
                length = sample.block_length(self.size, idx, self.block_size)

                # -- the single read of this baseline block -----------------
                raw = src.read(length)
                reads[idx] += 1
                bytes_read += len(raw)
                if len(raw) != length:
                    raise BaselineReadError(
                        f"baseline block {idx}: read {len(raw)} of {length} bytes"
                    )

                bad_read = False
                expected_block_sha = (
                    self.baseline_block_hashes[idx]
                    if idx < len(self.baseline_block_hashes)
                    else None
                )
                actually_read_sha = hashlib.sha256(raw).hexdigest()
                if expected_block_sha is not None and actually_read_sha != expected_block_sha:
                    bad_read = True
                    corrupt_seen.append(idx)
                if idx in self.bad_read_blocks:
                    # fault injection: corrupt the byte the bytes came back with
                    raw = bytes([raw[0] ^ 0xFF]) + raw[1:]
                    bad_read = True
                    corrupt_seen.append(idx)

                # -- target block -------------------------------------------
                if idx in self.rewrite_blocks:
                    # rewritten: target content comes from the target seed;
                    # it is not on the baseline, so the client must supply it
                    content = sample.rewrite_block(
                        self.seed, self.size, idx, self.block_size
                    )
                    repair.add(idx)
                else:
                    # unchanged (including blocks the baseline itself already
                    # had rewritten): reuse the bytes actually read
                    content = raw
                    if bad_read:
                        repair.add(idx)

                block_cache = len(raw) + len(content)
                peak = max(peak, block_cache)
                if block_cache > BODY_CACHE_LIMIT:
                    raise CacheLimitExceeded(
                        f"assembly body cache {block_cache} B exceeds "
                        f"limit {BODY_CACHE_LIMIT} B"
                    )

                out.write(content)
                assembled += len(content)
                if idx % 16 == 15 or idx == self.n_blocks - 1:
                    session.log(
                        f"baseline block {idx + 1}/{self.n_blocks} read once "
                        f"({len(raw)} B); target block prepared ({len(content)} B)"
                    )

        if assembled != self.size:
            raise BaselineReadError(
                f"assembled {assembled} bytes, expected target size {self.size}"
            )
        if max(reads) > 1:
            raise BaselineReadError(
                f"a baseline block was read {max(reads)} times (max once allowed)"
            )

        session.baseline_bytes_read = bytes_read
        session.baseline_blocks_read = sum(1 for n in reads if n)
        session.cache_peak = max(session.cache_peak, peak)
        session.corrupt_blocks_seen = corrupt_seen
        return AssemblyPass(
            assembled_bytes=assembled,
            blocks_assembled=self.n_blocks,
            repair_blocks=sorted(repair),
            work_path=work_path,
            baseline_bytes_read=bytes_read,
            baseline_blocks_read=sum(1 for n in reads if n),
            corrupt_blocks=corrupt_seen,
            cache_peak=peak,
        )

    def apply_repair_block(self, work_path: str, idx: int, data: bytes) -> None:
        length = sample.block_length(self.size, idx, self.block_size)
        if len(data) != length:
            raise BaselineReadError(
                f"repair block {idx} carries {len(data)} bytes, expected {length}"
            )
        with open(work_path, "r+b", buffering=0) as f:
            f.seek(idx * self.block_size)
            f.write(data)

    def finalize(
        self, work_path: str, out_dir: str, target_name: str, expected_sha256: str
    ) -> tuple[str | None, str, bool]:
        """Hash the patched image; only a matching image is saved.

        Returns ``(saved_path, sha256, match)``.  On mismatch nothing is
        moved into ``out_dir`` (the caller removes the working image), so a
        failed run leaves no new final artefact and the baseline file is
        untouched.
        """
        sha = hashlib.sha256()
        with open(work_path, "rb", buffering=0) as f:
            while True:
                chunk = f.read(256 * 1024)
                if not chunk:
                    break
                sha.update(chunk)
        digest = sha.hexdigest()
        if digest != expected_sha256:
            return None, digest, False
        os.makedirs(out_dir, exist_ok=True)
        final_path = os.path.join(out_dir, target_name)
        shutil.move(work_path, final_path)
        # leave no empty per-drill working directory behind
        try:
            os.rmdir(self.working_dir)
        except OSError:
            pass
        return final_path, digest, True
