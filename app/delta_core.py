"""Delta upload drill orchestration.

Flow (all on original path A, over the real QUIC server + relay A):

1. server walks the baseline file once and prepares the target image,
   collecting the blocks it cannot trust (rewritten blocks + bad baseline
   reads);
2. client connects through relay A and sends only the JSON header;
3. server replies with the repair plan (the block indices it needs);
4. client sends exactly those blocks' bodies on the same stream, then FIN;
5. server patches them in, checks the target SHA-256 and only saves the new
   file on a match; the receipt (回执) carries the requested metrics.

Nothing here touches path B: the delta drill is pinned to path A by
construction (the client connects to relay A and never registers relay B).
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import ssl
import uuid

from aioquic.asyncio import connect
from aioquic.quic.configuration import QuicConfiguration

from . import sample
from .assembler import DeltaAssembler
from .delta import BaselineMismatch, BaselineNotFound, DeltaSession, make_baseline
from .delta_proto import DELTA_ALPN, DeltaClientProtocol
from .wire import RepairParser, encode_block_record

logger = logging.getLogger("drill.delta_core")

MAX_FLOW = 1 << 26


class DeltaParams:
    def __init__(
        self,
        baseline_drill_id: str,
        seed: int | None,
        size: int | None,
        rewrite_blocks: list[int],
        corrupt_baseline_blocks: list[int] | None = None,
        pace_ms: int = 2,
        overall_timeout_s: float = 30.0,
    ) -> None:
        self.baseline_drill_id = baseline_drill_id
        self.seed = seed
        self.size = size
        self.rewrite_blocks = list(rewrite_blocks)
        self.corrupt_baseline_blocks = list(corrupt_baseline_blocks or [])
        self.baseline_rewrite_blocks: list[int] = []
        self.pace_ms = pace_ms
        self.overall_timeout_s = overall_timeout_s


class DeltaEngine:
    """Runs one delta drill against the shared QUIC server / relay A."""

    def __init__(self, core, params: DeltaParams) -> None:
        self.core = core
        self.params = params
        self.session: DeltaSession | None = None
        self.assembler: DeltaAssembler | None = None
        self.work_dir: str | None = None
        self.target_block_hashes: list[str] = []
        self.target_sha: str | None = None
        self._result_ready = asyncio.Event()
        self._work_path: str | None = None
        self._parser: RepairParser | None = None

    # -- called by the server protocol ------------------------------------

    def on_server_data(self, proto, stream_id, st, end_stream, session) -> None:
        if st["header"] is None:
            idx = st["buf"].find(b"\n")
            if idx < 0:
                return
            header = json.loads(bytes(st["buf"][:idx]).decode("utf-8"))
            del st["buf"][: idx + 1]
            st["header"] = header
            if header.get("type") != "delta-put":
                raise ValueError(f"unexpected header type {header.get('type')!r}")
            if header.get("client_target_sha256") != session.expected_sha256:
                raise ValueError(
                    "client target SHA-256 does not match the server's "
                    "expected target (seed/size/rewrite blocks disagree)"
                )
            self._send_plan(proto, stream_id, session)
            return

        if st["buf"]:
            if self._parser is None:
                raise ValueError("repair data arrived before the repair plan")
            for index, body in self._parser.feed(bytes(st["buf"])):
                self.assembler.apply_repair_block(self._work_path, index, body)
                session.client_sent_blocks.append(index)
                expected = sample.target_block(
                    session.seed,
                    session.size,
                    index,
                    session.rewrite_blocks,
                    session.baseline.rewrite_blocks,
                    sample.BLOCK_SIZE,
                )
                session.repair_block_matches[index] = body == expected
                session.log(
                    f"repair block {index} received ({len(body)} B), "
                    + ("matches the client's target block" if body == expected
                       else "DOES NOT match the client's target block")
                )
            st["buf"].clear()
            session.repair_bytes_received = self._parser.body_bytes

        if end_stream:
            if self._parser is None:
                raise ValueError("stream ended before the repair plan was sent")
            self._parser.finish()
            self._finalize(proto, stream_id, session)

    def _send_plan(self, proto, stream_id, session: DeltaSession) -> None:
        assert self.assembler is not None
        session.log(
            "server got delta header; walking the baseline once and preparing "
            "the target image"
        )
        result = self.assembler.run(session)
        self._work_path = result.work_path
        session.plan_blocks = list(result.repair_blocks)
        session.plan_digest = hashlib.sha256(
            json.dumps(
                {
                    "blocks": session.plan_blocks,
                    "baseline": session.baseline.drill_id,
                    "target": session.expected_sha256,
                },
                sort_keys=True,
            ).encode()
        ).hexdigest()
        session.log(
            f"baseline read once: {result.baseline_bytes_read} bytes, "
            f"body cache peak {result.cache_peak} B; "
            f"repair plan = blocks {session.plan_blocks}"
        )
        self._parser = RepairParser(session.size, sample.BLOCK_SIZE)
        plan = {
            "type": "repair-plan",
            "block_size": sample.BLOCK_SIZE,
            "blocks": session.plan_blocks,
            "client_target_sha256": session.expected_sha256,
            "plan_sha256": session.plan_digest,
        }
        proto._quic.send_stream_data(stream_id, (json.dumps(plan) + "\n").encode())
        proto.transmit()
        session.plan_sent = True

    def _finalize(self, proto, stream_id, session: DeltaSession) -> None:
        assert self.assembler is not None and self._work_path is not None
        if sorted(session.client_sent_blocks) != sorted(session.plan_blocks or []):
            raise ValueError(
                f"client sent blocks {sorted(session.client_sent_blocks)}, "
                f"server asked for {session.plan_blocks}"
            )
        session.log("client FIN; verifying the assembled target SHA-256")
        saved_path, digest, match = self.assembler.finalize(
            self._work_path,
            self.core.output_dir,
            session.target_name,
            session.expected_sha256,
        )
        session.assembly_sha256 = digest
        session.assembled_bytes = session.size
        session.blocks_assembled = session.n_blocks
        session.reused_blocks = session.n_blocks - len(session.plan_blocks or [])
        if match:
            session.result_saved = True
            session.target_saved_to = saved_path
            session.status = "success"
            session.reason = (
                "assembled from the baseline plus repair blocks; SHA-256 matches "
                "the client target digest, new file saved"
            )
            session.log(f"target SHA-256 matches; saved to {saved_path}")
            # register the new file as a baseline for later delta drills; the
            # effective rewrite set is cumulative (baseline rewrites + this
            # drill's rewrites) so the target can be reproduced from seed/size
            self.core.store.register(
                make_baseline(
                    drill_id=session.target_name.rsplit(".", 1)[0],
                    name=session.target_name,
                    size=session.size,
                    seed=session.seed,
                    rewrite_blocks=sorted(
                        set(session.baseline.rewrite_blocks)
                        | set(session.rewrite_blocks)
                    ),
                    sha256=digest,
                    saved_to=saved_path,
                    block_hashes=self.target_block_hashes,
                )
            )
        else:
            session.status = "failed"
            session.reason = (
                f"assembled SHA-256 {digest[:16]}… does not match the client "
                f"target {session.expected_sha256[:16]}…; baseline kept, no new "
                "final file saved"
            )
            session.log(session.reason)
            self._discard_work_file()
        self._send_receipt(proto, stream_id, session)

    def _discard_work_file(self) -> None:
        if self._work_path and os.path.exists(self._work_path):
            try:
                os.unlink(self._work_path)
            except OSError:
                logger.warning("could not remove working image %s", self._work_path)
        self._work_path = None
        if self.work_dir:
            try:
                os.rmdir(self.work_dir)
            except OSError:
                pass

    def _send_receipt(self, proto, stream_id, session: DeltaSession) -> None:
        receipt = session.result()
        proto._quic.send_stream_data(
            stream_id,
            (json.dumps(receipt, ensure_ascii=False) + "\n").encode(),
            end_stream=True,
        )
        proto.transmit()
        session.log("receipt (回执) sent on the upload stream")
        self._result_ready.set()

    def fail(self, proto, stream_id, session: DeltaSession, exc: Exception) -> None:
        session.status = "failed"
        session.error = f"{type(exc).__name__}: {exc}"
        session.reason = "delta drill failed before a verifiable target was assembled"
        session.log(f"delta drill error: {session.error}")
        self._discard_work_file()
        if not self._result_ready.is_set():
            try:
                self._send_receipt(proto, stream_id, session)
            except Exception:  # noqa: BLE001 - connection may already be gone
                self._result_ready.set()

    # -- entry point -------------------------------------------------------

    async def run(self) -> dict:
        core = self.core
        p = self.params
        baseline = core.store.resolve_delta_baseline(
            p.baseline_drill_id, p.seed, p.size
        )
        rewrite_blocks = sample.validate_rewrite_blocks(
            p.rewrite_blocks, baseline.size
        )
        bad_read_blocks = sample.validate_rewrite_blocks(
            p.corrupt_baseline_blocks, baseline.size
        )
        size = baseline.size
        seed = baseline.seed
        assert seed is not None
        p.baseline_rewrite_blocks = list(baseline.rewrite_blocks)

        baseline_rewrites = baseline.rewrite_blocks
        self.target_block_hashes = sample.target_block_hashes(
            seed, size, rewrite_blocks, baseline_rewrites
        )
        self.target_sha = sample.target_sha256(
            seed, size, rewrite_blocks, baseline_rewrites
        )

        target_id = uuid.uuid4().hex[:12]
        target_name = f"delta-{target_id}.bin"
        session = DeltaSession(
            baseline=baseline,
            rewrite_blocks=rewrite_blocks,
            corrupt_blocks=bad_read_blocks,
            expected_sha256=self.target_sha,
            target_name=target_name,
        )
        session.seed = seed
        self.session = session
        core.delta_session = session
        core.delta_engine = self
        core.delta_path_packets = {"A": 0, "B": 0}
        self.work_dir = os.path.join(core.work_root, target_name)
        self.assembler = DeltaAssembler(
            baseline_path=baseline.saved_to,
            size=size,
            seed=seed,
            baseline_block_hashes=baseline.block_hashes,
            baseline_rewrite_blocks=baseline_rewrites,
            rewrite_blocks=rewrite_blocks,
            bad_read_blocks=bad_read_blocks,
            working_dir=self.work_dir,
        )
        session.log(
            f"delta drill {target_id} on baseline {baseline.drill_id} "
            f"(seed={seed}, size={size}, rewrite={rewrite_blocks}, "
            f"corrupt_baseline={bad_read_blocks}); upload pinned to path A"
        )

        client_config = QuicConfiguration(
            is_client=True,
            alpn_protocols=DELTA_ALPN,
            max_data=MAX_FLOW,
            max_stream_data=MAX_FLOW,
            idle_timeout=30,
        )
        client_config.verify_mode = ssl.CERT_NONE  # self-signed drill cert

        sent = 0
        try:
            async with connect(
                core.relay_a_addr[0],
                core.relay_a_addr[1],
                configuration=client_config,
                create_protocol=lambda *a, **kw: DeltaClientProtocol(
                    *a, core=core, **kw
                ),
            ) as client:
                stream_id = client._quic.get_next_available_stream_id()
                header_obj = {
                    "type": "delta-put",
                    "baseline_drill_id": baseline.drill_id,
                    "seed": seed,
                    "size": size,
                    "rewrite_blocks": rewrite_blocks,
                    "client_target_sha256": self.target_sha,
                    "target_name": target_name,
                }
                # the header length is part of the header itself (self-referential
                # by one byte either way); account the payload we actually send
                header = (json.dumps(header_obj) + "\n").encode()
                session.header_bytes_received = len(header)
                client._quic.send_stream_data(stream_id, header)
                client.transmit()
                session.log(
                    f"client sent header only ({len(header) + 1} B), no body yet"
                )

                await asyncio.wait_for(client.plan_event.wait(), timeout=15)
                plan = client.plan or {}
                if plan.get("type") != "repair-plan":
                    raise RuntimeError(f"bad plan from server: {plan!r}")
                wanted = plan["blocks"]
                session.log(f"client got repair plan: send blocks {wanted}")

                sent = await self._send_repair_blocks(
                    client, stream_id, seed, size, wanted, rewrite_blocks
                )
                session.log(
                    f"client sent only {len(wanted)} block(s), {sent} body "
                    "bytes, then FIN"
                )

                await asyncio.wait_for(client.receipt_done, timeout=20)
                session.log("receipt (回执) received from server")
        except Exception as exc:  # noqa: BLE001 - reported in the result
            if session.status != "failed":
                session.status = "failed"
                session.error = f"{type(exc).__name__}: {exc}"
                session.reason = "delta drill did not complete"
                session.log(f"delta drill error: {session.error}")
            self._discard_work_file()
        finally:
            core.delta_session = None
            core.delta_engine = None
            self.session = None

        result = session.result()
        result["quic"]["target_body_bytes_received"] = sent
        result["quic"]["target_body_bytes_sent"] = sent
        result["comparison"] = {
            "baseline_bytes": size,
            "full_upload_body_bytes": size,
            "delta_body_bytes": sent,
            "delta_vs_full_ratio": round(sent / size, 6) if size else None,
            "path_packets": dict(core.delta_path_packets),
        }
        # keep block_hashes out of the nested baseline echo (internal detail)
        return result

    async def _send_repair_blocks(
        self,
        client,
        stream_id,
        seed: int,
        size: int,
        wanted: list[int],
        rewrite_blocks: list[int],
    ) -> int:
        """CLIENT side: stream only the blocks the server's plan asked for.

        Rewritten blocks carry the target (rewritten) content; a bad-read
        unchanged block carries the clean baseline content the client holds.
        """
        sent = 0
        for n, index in enumerate(wanted):
            body = sample.target_block(
                seed,
                size,
                index,
                rewrite_blocks,
                self.params.baseline_rewrite_blocks,
                sample.BLOCK_SIZE,
            )
            client._quic.send_stream_data(
                stream_id,
                encode_block_record(index, body),
                end_stream=(n == len(wanted) - 1),
            )
            client.transmit()
            sent += len(body)
            session = self.session
            if session is not None:
                session.log(f"client sent repair block {index} ({len(body)} B)")
            if self.params.pace_ms:
                await asyncio.sleep(self.params.pace_ms / 1000)
        if not wanted:
            client._quic.send_stream_data(stream_id, b"", end_stream=True)
            client.transmit()
        return sent
