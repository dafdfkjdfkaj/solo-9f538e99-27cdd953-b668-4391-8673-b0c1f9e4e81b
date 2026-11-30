"""FastAPI front-end for the QUIC path-switch / delta upload drill.

Open /docs and launch a drill with POST /api/drill (full upload with path
switch) or POST /api/drill/delta (block-difference upload on path A).  The
whole exercise runs inside this service: a QUIC server (aioquic), two local
UDP relay paths (original A / backup B) and a QUIC client.
"""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from typing import Literal

from fastapi import FastAPI, HTTPException
from fastapi.responses import RedirectResponse
from pydantic import BaseModel, Field

from .core import DrillBusyError, DrillCore, DrillParams
from .delta import BODY_CACHE_LIMIT, BaselineMismatch, BaselineNotFound
from .delta_core import DeltaParams
from .sample import BLOCK_SIZE, MAX_REWRITE_BLOCKS, block_count

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(name)s %(levelname)s %(message)s",
)
logger = logging.getLogger("drill.main")

core = DrillCore.from_env()


@asynccontextmanager
async def lifespan(app: FastAPI):
    await core.start()
    logger.info("drill core up; swagger UI at /docs")
    yield
    await core.stop()


app = FastAPI(
    title="采集器上传换路 / 差量传演练 API",
    description=(
        "采集器经 QUIC 上传诊断文件的演练。\n\n"
        "* **POST /api/drill**：整份上传 + 换路演练。两路本地 UDP 转发（原路 A / 备用路 B），"
        "收到半份文件时探测备用路（可模拟任一方向断流），探测期间原路照传；备用路送达后续"
        "正文并带回回执后、在文件收完前关闭原路；备用路不通则报告失败、原路传到结束。\n"
        "* **POST /api/drill/delta**：差量上传演练。给出已落盘基准的演练号与样例 seed/size，"
        "改写至多 4 个 64 KiB 块；服务端把基准逐块读一次并对照目标核对，只让客户端补发"
        "缺失/改写的块，固定走原路 A，缺块协商与补传都经真实 QUIC。\n"
        "* **GET /api/baselines**：已登记的可做差量基准的演练列表。"
    ),
    version="1.1.0",
    lifespan=lifespan,
)


class DrillRequest(BaseModel):
    mode: Literal["full", "delta"] = Field(
        "full",
        description=(
            "演练类型。full=整份上传 + 换路（本接口原有流程）；"
            "delta=差量上传（等价于 POST /api/drill/delta，额外读取 "
            "baseline_drill_id / corrupt_baseline_blocks 字段）"
        ),
    )
    size: int = Field(
        2_000_000, ge=65_536, le=32_000_000, description="样例文件大小（字节）"
    )
    chunk_size: int = Field(16_000, ge=1_000, le=64_000, description="每次写入的字节数")
    pace_ms: int = Field(20, ge=0, le=1_000, description="每块发送间隔毫秒数（演练节奏）")
    backup_cut: Literal["none", "up", "down"] = Field(
        "none",
        description="备用路断流方向：up=客户端→服务端，down=服务端→客户端，none=不断流",
    )
    probe_timeout_ms: int = Field(
        600, ge=100, le=10_000, description="备用路探测超时（毫秒）"
    )
    settle_ms: int = Field(
        100, ge=0, le=2_000, description="换路后、关原路前的稳定等待（毫秒）"
    )
    seed: int | None = Field(
        None, description="样例文件内容随机种子（可复现；成功的整份演练会登记为差量基准）"
    )
    rewrite_blocks: list[int] = Field(
        default_factory=list,
        description=(
            f"要改写的 64 KiB 块下标（至多 {MAX_REWRITE_BLOCKS} 个）。"
            "整份模式下，改写后的文件作为整份上传并登记为基准；差量模式下为本次目标要改写的块"
        ),
    )
    baseline_drill_id: str | None = Field(
        None,
        description="仅 mode=delta：基准演练号（GET /api/baselines 可查）",
    )
    corrupt_baseline_blocks: list[int] = Field(
        default_factory=list,
        description="仅 mode=delta：模拟基准读出坏字节的块下标（这些块由客户端补传）",
    )
    overall_timeout_s: float = Field(30.0, ge=5.0, le=120.0, description="演练总超时（秒）")


class DeltaDrillRequest(BaseModel):
    baseline_drill_id: str = Field(
        ..., description="基准演练号（整份演练成功返回的 drill_id，或差量演练的 target_id）"
    )
    seed: int = Field(..., description="原样例随机种子（须与基准一致）")
    size: int | None = Field(
        None,
        description=f"原样例大小（字节，须与基准一致；不填则取基准记录）",
    )
    rewrite_blocks: list[int] = Field(
        default_factory=list,
        description=f"要改写的 64 KiB 块下标，至多 {MAX_REWRITE_BLOCKS} 个",
    )
    corrupt_baseline_blocks: list[int] = Field(
        default_factory=list,
        description=(
            "模拟基准读出坏字节的块下标（每块仍只读一次）；这些块会由客户端补传"
        ),
    )
    pace_ms: int = Field(2, ge=0, le=1_000, description="补传块之间的间隔毫秒数")
    overall_timeout_s: float = Field(30.0, ge=5.0, le=120.0, description="演练总超时（秒）")


@app.get("/", include_in_schema=False)
async def root():
    return RedirectResponse("/docs")


@app.get("/api/health")
async def health():
    return {
        "status": "ok",
        "docs": "/docs",
        "drill_endpoint": "POST /api/drill",
        "delta_drill_endpoint": "POST /api/drill/delta",
        "delta_body_cache_limit_bytes": BODY_CACHE_LIMIT,
        "delta_block_size": BLOCK_SIZE,
        "delta_max_rewrite_blocks": MAX_REWRITE_BLOCKS,
    }


@app.get("/api/paths")
async def paths():
    """两路 UDP 转发的实时状态与计数。"""
    return {
        "quic_server": core.quic_addr,
        "path_a_original": {"relay": core.relay_a_addr, **core.relay_a.stats()},
        "path_b_backup": {"relay": core.relay_b_addr, **core.relay_b.stats()},
        "drill_running": core.lock.locked(),
    }


@app.get("/api/baselines")
async def baselines():
    """已登记的可做差量基准（seed/size/块大小/块数）。"""
    out = []
    if core.store is not None:
        import glob
        import json
        import os

        for path in sorted(glob.glob(os.path.join(core.store.root, "*.json"))):
            try:
                with open(path, "r", encoding="utf-8") as f:
                    raw = json.load(f)
            except (OSError, ValueError):
                continue
            info = core.store.get(raw["drill_id"])
            out.append(info.to_dict())
    out.sort(key=lambda b: b["created_at"], reverse=True)
    return {"block_size": BLOCK_SIZE, "baselines": out}


@app.post("/api/drill")
async def run_drill(req: DrillRequest):
    """上传演练。

    * `mode=full`（默认）：整份上传 + 换路。返回换路结果、各路实收包数、关原路时已收
      字节数和成品 SHA-256；带 seed 的成功演练会登记为差量基准（返回 `baseline_id`）。
    * `mode=delta`：差量上传，固定走原路 A，只补发服务端需要的块。需同时给出
      `baseline_drill_id`、`seed`、`size`、`rewrite_blocks`（及可选的
      `corrupt_baseline_blocks`）。
    """
    if req.mode == "delta":
        _delta_request_fields(req)
        try:
            return await core.run_delta(_delta_params_from(req))
        except DrillBusyError:
            raise HTTPException(status_code=409, detail="another drill is already running")
        except BaselineNotFound as exc:
            raise HTTPException(status_code=404, detail=str(exc))
        except (BaselineMismatch, ValueError) as exc:
            raise HTTPException(status_code=422, detail=str(exc))

    try:
        params = DrillParams(
            size=req.size,
            chunk_size=req.chunk_size,
            pace_ms=req.pace_ms,
            backup_cut=req.backup_cut,
            probe_timeout_ms=req.probe_timeout_ms,
            settle_ms=req.settle_ms,
            seed=req.seed,
            rewrite_blocks=req.rewrite_blocks,
            overall_timeout_s=req.overall_timeout_s,
        )
        return await core.run_drill(params)
    except DrillBusyError:
        raise HTTPException(status_code=409, detail="another drill is already running")
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))


def _delta_params_from(req: DrillRequest | DeltaDrillRequest) -> DeltaParams:
    return DeltaParams(
        baseline_drill_id=req.baseline_drill_id,
        seed=req.seed,
        size=req.size,
        rewrite_blocks=req.rewrite_blocks,
        corrupt_baseline_blocks=req.corrupt_baseline_blocks,
        pace_ms=req.pace_ms,
        overall_timeout_s=req.overall_timeout_s,
    )


def _delta_request_fields(req: DrillRequest) -> None:
    if not req.baseline_drill_id:
        raise HTTPException(
            status_code=422,
            detail="mode=delta requires baseline_drill_id (see GET /api/baselines)",
        )
    if req.seed is None:
        raise HTTPException(status_code=422, detail="mode=delta requires seed")
    if not req.rewrite_blocks and not req.corrupt_baseline_blocks:
        raise HTTPException(
            status_code=422,
            detail=(
                "mode=delta needs at least one rewrite_blocks or "
                "corrupt_baseline_blocks entry"
            ),
        )


@app.post("/api/drill/delta")
async def run_delta_drill(req: DeltaDrillRequest):
    """差量上传演练：固定走原路 A，只补发服务端需要的块。

    响应要点：`status`（success/failed）、`target.sha256_match`、
    `baseline_read.bytes_read`（基准实读字节数）、
    `assembly.body_cache_peak_bytes`（组装正文缓存峰值）、
    `quic.target_body_bytes_received`（QUIC 流实收的正文字节数）。
    """
    try:
        return await core.run_delta(_delta_params_from(req))
    except DrillBusyError:
        raise HTTPException(status_code=409, detail="another drill is already running")
    except BaselineNotFound as exc:
        raise HTTPException(status_code=404, detail=str(exc))
    except (BaselineMismatch, ValueError) as exc:
        raise HTTPException(status_code=422, detail=str(exc))
