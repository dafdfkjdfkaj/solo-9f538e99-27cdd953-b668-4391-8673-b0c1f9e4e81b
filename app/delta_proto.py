"""QUIC endpoints for the delta upload drill (aioquic based).

The delta drill reuses the same QUIC server and the two local UDP relays as
the full-upload drill, but always stays on **original path A** — the point is
to exercise the block-difference negotiation and the repair transfer over a
real QUIC stream, not the path switch.

Wire protocol, on a single client-initiated bidirectional stream:

    client -> server   "<json header>\\n"                  (no FIN yet)
    server -> client   "<json plan>\\n"                    (blocks to send)
    client -> server   [0x01][index u32be][body] *, then FIN
    server -> client   "<json receipt>\\n", then FIN        (回执)

The client sends **only** the 64 KiB blocks the server asked for.  The server
assembles the target from the baseline file on disk plus those repair blocks
and replies on the same stream.
"""

from __future__ import annotations

import asyncio
import json
import logging

from aioquic.asyncio.protocol import QuicConnectionProtocol
from aioquic.quic.events import ConnectionTerminated, StreamDataReceived

from .quic_parts import DELTA_ALPN

logger = logging.getLogger("drill.quic_delta")


class DeltaClientProtocol(QuicConnectionProtocol):
    """Client side of the delta drill: header, plan, repair blocks, receipt."""

    def __init__(self, *args, core=None, **kwargs):
        super().__init__(*args, **kwargs)
        self._core = core
        self._buf = bytearray()
        self.plan: dict | None = None
        self.plan_event = asyncio.Event()
        self.receipt: dict | None = None
        self.receipt_done: asyncio.Future = self._loop.create_future()

    def quic_event_received(self, event) -> None:
        if isinstance(event, StreamDataReceived):
            self._buf += event.data
            self._consume(event.end_stream)
        elif isinstance(event, ConnectionTerminated):
            if not self.plan_event.is_set():
                self.plan_event.set()
            if not self.receipt_done.done():
                self.receipt_done.set_exception(
                    ConnectionError(
                        f"connection terminated: {event.reason_phrase}"
                    )
                )

    def _consume(self, end_stream: bool) -> None:
        if self.plan is None:
            idx = self._buf.find(b"\n")
            if idx < 0:
                return
            self.plan = json.loads(bytes(self._buf[:idx]).decode("utf-8"))
            del self._buf[: idx + 1]
            self.plan_event.set()
        if (
            self.plan is not None
            and end_stream
            and not self.receipt_done.done()
            and self._buf
        ):
            # anything after the plan on this stream is the receipt
            self.receipt = json.loads(bytes(self._buf).decode("utf-8"))
            self._buf.clear()
            self.receipt_done.set_result(self.receipt)
