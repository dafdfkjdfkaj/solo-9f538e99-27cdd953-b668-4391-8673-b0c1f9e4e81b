"""End-to-end tests over the real QUIC server + relay A.

These spin up the DrillCore in-process (QUIC listener, two UDP relays) and
drive both the full-upload drill and the delta drill through the same public
entry points the API uses.
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import socket

import pytest

from app.core import DrillCore, DrillParams
from app.delta_core import DeltaParams

pytestmark = pytest.mark.asyncio

# pytest-asyncio: run each test on a fresh event loop


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def make_core(tmp_path) -> DrillCore:
    ports = {name: free_port() for name in ("quic", "a", "b")}
    return DrillCore(
        host="127.0.0.1",
        quic_port=ports["quic"],
        relay_a_port=ports["a"],
        relay_b_port=ports["b"],
        data_dir=str(tmp_path / "data"),
    )


async def test_full_then_delta(tmp_path):
    core = make_core(tmp_path)
    await core.start()
    try:
        size = 1 << 20
        seed = 4242
        full = await core.run_drill(
            DrillParams(
                size=size,
                seed=seed,
                chunk_size=64000,
                pace_ms=1,
                backup_cut="none",
                overall_timeout_s=30,
            )
        )
        assert full["file"]["sha256_match"] is True, full.get("error")
        baseline_id = full["baseline_id"]
        assert baseline_id

        delta = await core.run_delta(
            DeltaParams(
                baseline_drill_id=baseline_id,
                seed=seed,
                size=size,
                rewrite_blocks=[5],
                corrupt_baseline_blocks=[11],
                pace_ms=0,
                overall_timeout_s=30,
            )
        )
        assert delta["status"] == "success", delta.get("error") or delta.get("reason")
        assert delta["target"]["sha256_match"] is True
        # exactly the two untrusted blocks crossed the QUIC stream
        assert delta["delta_plan"]["client_sent_blocks"] == [5, 11]
        assert delta["quic"]["target_body_bytes_received"] == 2 * 65536
        assert delta["quic"]["header_bytes_received"] < 4096
        # baseline was read cover to cover, once per block
        assert delta["baseline_read"]["bytes_read"] == size
        assert delta["baseline_read"]["blocks_read"] == size // 65536
        assert delta["baseline_read"]["max_reads_per_block"] == 1
        assert delta["baseline_read"]["corrupt_blocks"] == [11]
        # assembly cache stays within the 256 KiB cap
        assert delta["assembly"]["body_cache_peak_bytes"] <= 256 * 1024
        assert delta["assembly"]["body_cache_within_limit"] is True
        # pinned to path A: relay B saw nothing
        assert delta["comparison"]["path_packets"]["B"] == 0
        assert delta["comparison"]["path_packets"]["A"] > 0
        # the saved target is exactly the client's target content
        saved = delta["target"]["saved_to"]
        assert saved and os.path.exists(saved)
        from app import sample

        expected = sample.target_sha256(seed, size, [5], [])
        assert hashlib.sha256(open(saved, "rb").read()).hexdigest() == expected
        # the baseline file is untouched
        base = core.store.get(baseline_id)
        assert (
            hashlib.sha256(open(base.saved_to, "rb").read()).hexdigest()
            == base.sha256
        )
        # work dirs are cleaned up
        assert os.listdir(core.work_root) == []
    finally:
        await core.stop()


async def test_delta_no_changes_sends_nothing(tmp_path):
    core = make_core(tmp_path)
    await core.start()
    try:
        size = 1 << 20
        seed = 77
        full = await core.run_drill(
            DrillParams(size=size, seed=seed, chunk_size=64000, pace_ms=1)
        )
        assert full["file"]["sha256_match"]
        delta = await core.run_delta(
            DeltaParams(
                baseline_drill_id=full["baseline_id"],
                seed=seed,
                size=size,
                rewrite_blocks=[],
                corrupt_baseline_blocks=[],
                pace_ms=0,
            )
        )
        assert delta["status"] == "success", delta.get("error")
        assert delta["quic"]["target_body_bytes_received"] == 0
        assert delta["delta_plan"]["client_sent_blocks"] == []
        assert delta["target"]["sha256_match"] is True
    finally:
        await core.stop()


async def test_delta_failure_keeps_baseline_and_saves_nothing(tmp_path, monkeypatch):
    """The client streams a wrong repair block: assembly must not verify, so
    no new final file is saved and the baseline stays intact."""
    core = make_core(tmp_path)
    await core.start()
    try:
        size = 1 << 20
        seed = 91
        full = await core.run_drill(
            DrillParams(size=size, seed=seed, chunk_size=64000, pace_ms=1)
        )
        assert full["file"]["sha256_match"]
        before_files = set(os.listdir(core.output_dir))

        # corrupt only the bytes the client streams (not the target digest)
        import app.delta_core as delta_core

        real_encode = delta_core.encode_block_record

        def tampered_encode(index, body):
            if index == 5:
                body = bytes([body[0] ^ 0x01]) + body[1:]
            return real_encode(index, body)

        monkeypatch.setattr(delta_core, "encode_block_record", tampered_encode)

        engine = delta_core.DeltaEngine(
            core,
            DeltaParams(
                baseline_drill_id=full["baseline_id"],
                seed=seed,
                size=size,
                rewrite_blocks=[5],
                pace_ms=0,
            ),
        )
        core.delta_engine = engine
        result = await asyncio.wait_for(engine.run(), timeout=30)

        assert result["status"] == "failed", result
        assert result["target"]["sha256_match"] is False
        assert result["target"]["saved"] is False
        assert result["target"]["saved_to"] is None
        assert set(os.listdir(core.output_dir)) == before_files
        # baseline still intact, working dirs cleaned up
        base = core.store.get(full["baseline_id"])
        assert hashlib.sha256(open(base.saved_to, "rb").read()).hexdigest() == base.sha256
        assert os.listdir(core.work_root) == []
    finally:
        await core.stop()

