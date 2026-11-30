"""Baseline registry and delta-upload session state.

A *baseline* (基准) is a previously saved drill result: the full sample file,
its ``seed``/``size`` and its SHA-256.  A delta drill references that baseline
by drill id, rewrites up to :data:`MAX_REWRITE_BLOCKS` 64 KiB blocks into a new
target file, and reuses every other block from the baseline file on disk.

The server never holds the whole target in memory: it walks the baseline once,
verifying each block as it is read, and only buffers the block being read plus
the block being assembled.  That body cache is capped at
:data:`BODY_CACHE_LIMIT` (256 KiB).
"""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass, field

from .sample import BLOCK_SIZE, block_count

BODY_CACHE_LIMIT = 256 * 1024  # 组装正文内存缓存上限


class BaselineNotFound(Exception):
    pass


class BaselineMismatch(Exception):
    pass


def _file_sha256(path: str) -> str:
    import hashlib

    sha = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            chunk = f.read(256 * 1024)
            if not chunk:
                break
            sha.update(chunk)
    return sha.hexdigest()


@dataclass
class BaselineInfo:
    drill_id: str
    name: str
    size: int
    seed: int | None
    rewrite_blocks: list[int]
    sha256: str
    saved_to: str
    block_hashes: list[str] = field(default_factory=list)
    created_at: str = field(default_factory=lambda: time.strftime("%Y-%m-%dT%H:%M:%S"))

    def to_dict(self) -> dict:
        return {
            "drill_id": self.drill_id,
            "name": self.name,
            "size": self.size,
            "seed": self.seed,
            "rewrite_blocks": list(self.rewrite_blocks),
            "sha256": self.sha256,
            "saved_to": self.saved_to,
            "block_hashes": list(self.block_hashes),
            "created_at": self.created_at,
            "blocks": block_count(self.size),
            "block_size": BLOCK_SIZE,
        }

    @classmethod
    def from_dict(cls, raw: dict) -> "BaselineInfo":
        return cls(
            drill_id=raw["drill_id"],
            name=raw["name"],
            size=int(raw["size"]),
            seed=raw["seed"],
            rewrite_blocks=sorted(int(i) for i in raw.get("rewrite_blocks") or []),
            sha256=raw["sha256"],
            saved_to=raw["saved_to"],
            block_hashes=list(raw.get("block_hashes") or []),
            created_at=raw.get("created_at", ""),
        )


def make_baseline(
    drill_id: str,
    name: str,
    size: int,
    seed: int | None,
    rewrite_blocks: list[int],
    sha256: str,
    saved_to: str,
    block_hashes: list[str],
    created_at: str | None = None,
) -> BaselineInfo:
    info = BaselineInfo(
        drill_id=drill_id,
        name=name,
        size=size,
        seed=seed,
        rewrite_blocks=sorted(rewrite_blocks),
        sha256=sha256,
        saved_to=saved_to,
        block_hashes=list(block_hashes),
    )
    if created_at:
        info.created_at = created_at
    return info


class BaselineStore:
    """On-disk registry of saved baselines (one manifest JSON per baseline)."""

    def __init__(self, root: str) -> None:
        self.root = root
        os.makedirs(root, exist_ok=True)
        self._cache: dict[str, BaselineInfo] = {}

    def _manifest_path(self, drill_id: str) -> str:
        return os.path.join(self.root, f"{drill_id}.json")

    def register(self, info: BaselineInfo) -> None:
        self._cache[info.drill_id] = info
        tmp = self._manifest_path(info.drill_id) + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(info.to_dict(), f, ensure_ascii=False, indent=2)
        os.replace(tmp, self._manifest_path(info.drill_id))

    def get(self, drill_id: str) -> BaselineInfo:
        info = self._cache.get(drill_id)
        if info is None:
            path = self._manifest_path(drill_id)
            if not os.path.exists(path):
                raise BaselineNotFound(f"baseline drill {drill_id!r} not found")
            with open(path, "r", encoding="utf-8") as f:
                info = BaselineInfo.from_dict(json.load(f))
            self._cache[drill_id] = info
        if not os.path.exists(info.saved_to):
            raise BaselineNotFound(
                f"baseline file for drill {drill_id!r} is missing on disk "
                f"({info.saved_to})"
            )
        return info

    def resolve_delta_baseline(
        self,
        baseline_drill_id: str,
        seed: int | None,
        size: int | None,
    ) -> BaselineInfo:
        """Look up a baseline, check seed/size, and confirm the baseline file
        on disk still matches the recorded SHA-256 before trusting it."""
        info = self.get(baseline_drill_id)
        if info.seed is None:
            raise BaselineMismatch(
                f"baseline {info.drill_id} was saved without a seed; "
                "delta drills need a reproducible (seeded) baseline"
            )
        if seed is None:
            raise BaselineMismatch(
                f"seed is required for a delta drill on baseline {info.drill_id} "
                f"(baseline seed is {info.seed})"
            )
        if seed != info.seed:
            raise BaselineMismatch(
                f"seed {seed} does not match baseline {info.drill_id} seed {info.seed}"
            )
        if size is not None and size != info.size:
            raise BaselineMismatch(
                f"size {size} does not match baseline {info.drill_id} size {info.size}"
            )
        actual = _file_sha256(info.saved_to)
        if actual != info.sha256:
            raise BaselineMismatch(
                f"baseline file {info.saved_to} no longer matches its recorded "
                f"SHA-256 (disk {actual[:16]}…, recorded {info.sha256[:16]}…); "
                "refusing to use it as a delta baseline"
            )
        return info


class DeltaSession:
    """Server-side state of one delta drill."""

    def __init__(
        self,
        baseline: BaselineInfo,
        rewrite_blocks: list[int],
        corrupt_blocks: list[int],
        expected_sha256: str,
        target_name: str,
    ) -> None:
        self.baseline = baseline
        self.rewrite_blocks = sorted(rewrite_blocks)
        self.corrupt_blocks = sorted(corrupt_blocks)
        self.expected_sha256 = expected_sha256
        self.target_name = target_name
        self.size = baseline.size
        self.n_blocks = block_count(baseline.size)

        # server -> client repair negotiation
        self.plan_sent = False
        self.plan_blocks: list[int] | None = None
        self.plan_digest: str | None = None
        self.client_sent_blocks: list[int] = []
        self.repair_block_matches: dict[int, bool] = {}
        self.repair_bytes_received = 0
        self.repair_complete = False

        # assembly counters (server side)
        self.assembled_bytes = 0
        self.blocks_assembled = 0
        self.reused_blocks = 0
        self.assembly_sha256: str | None = None
        self.baseline_bytes_read = 0
        self.baseline_blocks_read = 0
        self.corrupt_blocks_seen: list[int] = []
        self.cache_peak = 0

        # bytes on the QUIC stream (the client->server body direction)
        self.header_bytes_received = 0
        self.target_body_bytes_received = 0
        self.target_body_bytes_sent = 0
        self.repair_stream_id: int | None = None

        self.target_saved_to: str | None = None
        self.result_saved = False
        self.status: str | None = None
        self.reason: str | None = None
        self.error: str | None = None
        self.timeline: list[dict] = []
        self.t0 = time.monotonic()

    # -- helpers -----------------------------------------------------------

    def log(self, msg: str) -> None:
        t = (time.monotonic() - self.t0) * 1000
        self.timeline.append({"t_ms": round(t, 1), "event": msg})

    # -- result ------------------------------------------------------------

    def result(self) -> dict:
        return {
            "mode": "delta",
            "status": self.status or "failed",
            "reason": self.reason,
            "error": self.error,
            "baseline": {
                "drill_id": self.baseline.drill_id,
                "name": self.baseline.name,
                "size": self.baseline.size,
                "seed": self.baseline.seed,
                "sha256": self.baseline.sha256,
                "saved_to": self.baseline.saved_to,
                "rewrite_blocks": self.baseline.rewrite_blocks,
            },
            "target": {
                "name": self.target_name,
                "size": self.size,
                "rewrite_blocks": self.rewrite_blocks,
                "corrupt_baseline_blocks": self.corrupt_blocks,
                "sha256_expected": self.expected_sha256,
                "sha256_assembled": self.assembly_sha256,
                "sha256_match": (
                    self.assembly_sha256 == self.expected_sha256
                    if self.assembly_sha256 is not None
                    else False
                ),
                "saved_to": self.target_saved_to,
                "saved": self.result_saved,
            },
            "delta_plan": {
                "block_size": BLOCK_SIZE,
                "blocks": self.n_blocks,
                "rewritten_blocks": self.rewrite_blocks,
                "corrupt_baseline_blocks": self.corrupt_blocks,
                "server_planned_blocks": self.plan_blocks,
                "plan_sha256": self.plan_digest,
                "client_sent_blocks": sorted(self.client_sent_blocks),
                "repair_blocks_match_client_target": all(
                    self.repair_block_matches.get(i, False)
                    for i in (self.client_sent_blocks or [])
                ),
                "unchanged_blocks_reused": self.reused_blocks,
            },
            "baseline_read": {
                "bytes_read": self.baseline_bytes_read,
                "blocks_read": self.baseline_blocks_read,
                "corrupt_blocks": sorted(set(self.corrupt_blocks_seen)),
                "max_reads_per_block": 1,
            },
            "assembly": {
                "body_cache_peak_bytes": self.cache_peak,
                "body_cache_limit_bytes": BODY_CACHE_LIMIT,
                "body_cache_within_limit": self.cache_peak <= BODY_CACHE_LIMIT,
                "blocks_assembled": self.blocks_assembled,
                "bytes_assembled": self.assembled_bytes,
            },
            "quic": {
                "target_body_bytes_received": self.target_body_bytes_received,
                "header_bytes_received": self.header_bytes_received,
                "repair_bytes_received": self.repair_bytes_received,
                "path": "A",
            },
            "timeline": self.timeline,
            "duration_ms": round((time.monotonic() - self.t0) * 1000, 1),
        }
