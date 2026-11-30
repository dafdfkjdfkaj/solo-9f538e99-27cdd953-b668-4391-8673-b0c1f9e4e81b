"""Unit tests for delta assembly, wire framing and sample determinism."""

from __future__ import annotations

import hashlib
import os

import pytest

from app import sample
from app.assembler import DeltaAssembler
from app.delta import BODY_CACHE_LIMIT, DeltaSession, BaselineInfo
from app.wire import RepairParser, encode_block_record

SIZE = 1 << 20  # 1 MiB -> 16 blocks of 64 KiB
SEED = 1234


@pytest.fixture()
def baseline_file(tmp_path):
    path = tmp_path / "baseline.bin"
    path.write_bytes(sample.generate_sample(SEED, SIZE))
    info = BaselineInfo(
        drill_id="base00000001",
        name="baseline.bin",
        size=SIZE,
        seed=SEED,
        rewrite_blocks=[],
        sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
        saved_to=str(path),
        block_hashes=sample.block_hashes(path.read_bytes()),
    )
    return info


def make_session(info, rewrite, corrupt):
    target_sha = sample.target_sha256(SEED, SIZE, rewrite)
    return DeltaSession(
        baseline=info,
        rewrite_blocks=rewrite,
        corrupt_blocks=corrupt,
        expected_sha256=target_sha,
        target_name="delta-test.bin",
    )


def make_assembler(info, rewrite, corrupt, tmp_path):
    return DeltaAssembler(
        baseline_path=info.saved_to,
        size=info.size,
        seed=SEED,
        baseline_block_hashes=info.block_hashes,
        rewrite_blocks=rewrite,
        bad_read_blocks=corrupt,
        working_dir=str(tmp_path / "work"),
    )


def test_block_math():
    assert sample.BLOCK_SIZE == 65536
    assert sample.block_count(SIZE) == 16
    assert sample.block_count(65536) == 1
    assert sample.block_count(1) == 1
    # last short block
    assert sample.block_length(SIZE + 100, 16) == 100
    assert len(sample.generate_sample(SEED, SIZE + 100)) == SIZE + 100


def test_validate_rewrite_blocks():
    with pytest.raises(ValueError):
        sample.validate_rewrite_blocks([3, 1, 3], SIZE)  # duplicates rejected
    with pytest.raises(ValueError):
        sample.validate_rewrite_blocks([0, 1, 2, 3, 4], SIZE)
    with pytest.raises(ValueError):
        sample.validate_rewrite_blocks([16], SIZE)
    with pytest.raises(ValueError):
        sample.validate_rewrite_blocks([-1], SIZE)
    assert sample.validate_rewrite_blocks([15, 0], SIZE) == [0, 15]


def test_sample_deterministic_and_rewrite_differs():
    a = sample.generate_sample(SEED, SIZE)
    b = sample.generate_sample(SEED, SIZE)
    assert a == b
    rw = sample.generate_sample(SEED, SIZE, [5])
    assert rw != a
    assert rw[: 5 * 65536] == a[: 5 * 65536]
    assert rw[5 * 65536 : 6 * 65536] != a[5 * 65536 : 6 * 65536]
    assert rw[6 * 65536 :] == a[6 * 65536 :]


def test_full_assembly_rewrite_and_bad_read(baseline_file, tmp_path):
    session = make_session(baseline_file, [5], [11])
    asm = make_assembler(baseline_file, [5], [11], tmp_path)
    result = asm.run(session)
    assert result.repair_blocks == [5, 11]
    assert result.baseline_blocks_read == 16
    assert result.baseline_bytes_read == SIZE
    assert result.cache_peak <= BODY_CACHE_LIMIT
    assert result.corrupt_blocks == [11]

    # client sends only the two blocks of target content
    for idx in result.repair_blocks:
        body = sample.target_block(SEED, SIZE, idx, [5], [])
        asm.apply_repair_block(result.work_path, idx, body)
    path, digest, match = asm.finalize(
        result.work_path, str(tmp_path / "out"), "delta-test.bin",
        session.expected_sha256,
    )
    assert match
    assert path and os.path.exists(path)
    assert open(path, "rb").read() == sample.generate_sample(SEED, SIZE, [5])


def test_bad_read_only(baseline_file, tmp_path):
    session = make_session(baseline_file, [], [3])
    asm = make_assembler(baseline_file, [], [3], tmp_path)
    result = asm.run(session)
    assert result.repair_blocks == [3]
    for idx in result.repair_blocks:
        asm.apply_repair_block(result.work_path, idx, sample.baseline_block(SEED, SIZE, idx))
    _, _, match = asm.finalize(
        result.work_path, str(tmp_path / "out"), "x.bin", session.expected_sha256
    )
    assert match


def test_no_repair_needed(baseline_file, tmp_path):
    session = make_session(baseline_file, [], [])
    asm = make_assembler(baseline_file, [], [], tmp_path)
    result = asm.run(session)
    assert result.repair_blocks == []
    _, digest, match = asm.finalize(
        result.work_path, str(tmp_path / "out"), "x.bin", session.expected_sha256
    )
    assert match
    assert digest == hashlib.sha256(open(baseline_file.saved_to, "rb").read()).hexdigest()


def test_failed_digest_saves_nothing(baseline_file, tmp_path):
    session = make_session(baseline_file, [5], [])
    asm = make_assembler(baseline_file, [5], [], tmp_path)
    result = asm.run(session)
    # send tampered content for block 5
    asm.apply_repair_block(result.work_path, 5, b"x" * sample.block_length(SIZE, 5))
    before_baseline = open(baseline_file.saved_to, "rb").read()
    out_dir = tmp_path / "out"
    path, digest, match = asm.finalize(
        result.work_path, str(out_dir), "x.bin", session.expected_sha256
    )
    assert not match
    assert path is None
    assert not out_dir.exists() or not any(out_dir.iterdir())
    assert open(baseline_file.saved_to, "rb").read() == before_baseline


def test_repair_parser_framing():
    size = 3 * 65536
    parser = RepairParser(size, 65536)
    b0 = sample.baseline_block(SEED, size, 0)
    b2 = sample.baseline_block(SEED, size, 2)
    stream = encode_block_record(0, b0) + encode_block_record(2, b2)
    out = []
    for i in range(0, len(stream), 777):  # arbitrary splits
        out += parser.feed(stream[i : i + 777])
    parser.finish()
    assert [i for i, _ in out] == [0, 2]
    assert out[0][1] == b0 and out[1][1] == b2
    assert parser.body_bytes == len(b0) + len(b2)


def test_repair_parser_rejects_bad_index():
    p = RepairParser(65536, 65536)
    with pytest.raises(ValueError):
        p.feed(encode_block_record(5, b"x" * 10))


def test_repair_parser_rejects_truncation():
    p = RepairParser(65536, 65536)
    p.feed(encode_block_record(0, b"x" * 10)[:-1])
    with pytest.raises(ValueError):
        p.finish()


def test_short_last_block_and_cache(tmp_path):
    """Size not a multiple of 64 KiB: last block is short; cache stays bounded."""
    size = 5 * 65536 + 12345
    path = tmp_path / "b.bin"
    path.write_bytes(sample.generate_sample(SEED, size))
    info = BaselineInfo(
        drill_id="short0000001",
        name="b.bin",
        size=size,
        seed=SEED,
        rewrite_blocks=[],
        sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
        saved_to=str(path),
        block_hashes=sample.block_hashes(path.read_bytes()),
    )
    session = DeltaSession(
        baseline=info,
        rewrite_blocks=[5],
        corrupt_blocks=[2],
        expected_sha256=sample.target_sha256(SEED, size, [5]),
        target_name="short.bin",
    )
    asm = DeltaAssembler(
        baseline_path=str(path), size=size, seed=SEED,
        baseline_block_hashes=info.block_hashes,
        rewrite_blocks=[5], bad_read_blocks=[2],
        working_dir=str(tmp_path / "w"),
    )
    result = asm.run(session)
    assert result.repair_blocks == [2, 5]
    # last block is 12345 bytes and needs no repair
    assert result.baseline_bytes_read == size
    assert result.cache_peak <= BODY_CACHE_LIMIT
    for idx in result.repair_blocks:
        asm.apply_repair_block(
            result.work_path, idx, sample.target_block(SEED, size, idx, [5])
        )
    _, _, match = asm.finalize(
        result.work_path, str(tmp_path / "out"), "short.bin",
        session.expected_sha256,
    )
    assert match


def test_baseline_drift_rejected(tmp_path):
    from app.delta import BaselineStore

    path = tmp_path / "b.bin"
    path.write_bytes(sample.generate_sample(SEED, SIZE))
    store = BaselineStore(str(tmp_path / "baselines"))
    from app.delta import make_baseline

    info = make_baseline(
        drill_id="drift0000001", name="b.bin", size=SIZE, seed=SEED,
        rewrite_blocks=[], sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
        saved_to=str(path), block_hashes=sample.block_hashes(path.read_bytes()),
    )
    store.register(info)
    assert store.resolve_delta_baseline("drift0000001", SEED, SIZE).drill_id == "drift0000001"
    # tamper with the saved baseline file
    raw = bytearray(path.read_bytes())
    raw[100] ^= 0xFF
    path.write_bytes(raw)
    with pytest.raises(Exception) as exc:
        store.resolve_delta_baseline("drift0000001", SEED, SIZE)
    assert "no longer matches" in str(exc.value)
