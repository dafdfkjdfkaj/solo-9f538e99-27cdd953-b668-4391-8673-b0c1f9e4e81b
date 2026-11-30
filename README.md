# 采集器上传演练（FastAPI + aioquic）

采集器上传诊断文件时，值班员需要确认**备用出口能否接手**，以及**只改动几个块的重传**
能否只补差量。本服务用 FastAPI + aioquic 搭了两种可反复执行的演练：

1. **整份上传 + 换路**（`POST /api/drill`，`mode=full`）：客户端经**两路本地 UDP 转发**
   （原路 A / 备用路 B）向 QUIC 服务端实传一个样例文件，在**同一 QUIC 连接、同一上传流**
   上演练"收到半份 → 探测备用路 → 换路 → 收完前关原路"；备用路可模拟**任一方向断流**。
2. **差量上传**（`POST /api/drill/delta` 或 `mode=delta`）：给定已落盘的基准演练号与
   原样例 `seed`/`size`，改写至多 4 个 64 KiB 块；服务端逐块对照目标核对基准内容，
   只让客户端补发服务端需要的块。**固定走原路 A**，缺块协商与补传都经真实 QUIC 流。

## 快速开始

```bash
docker compose up --build
# 打开 http://127.0.0.1:8000/docs ，对 POST /api/drill 点 "Try it out"
# 整份：mode=full；差量：mode=delta（或直接用 POST /api/drill/delta）
```

本地裸跑（Python 3.11+）：

```bash
pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

测试：

```bash
pip install -r requirements-dev.txt
pytest -q                 # 单元 + 端到端（起真实 QUIC 服务、原地跑两种演练）
scripts/e2e.sh            # 对已启动服务跑 HTTP 级端到端
```

## 整份演练过程（`mode=full`）

1. 客户端经**转发路 A** 与 QUIC 服务端握手，在一条双向流（上传流）上发送
   `JSON 头 + 文件正文`，末尾 FIN；
2. 服务端实收**半个文件**时触发换路：客户端把备用路 B 登记为连接的第二条
   network path，aioquic 自动向 B 发 `PATH_CHALLENGE` 探测——**探测期间正文
   继续走路 A**（`backup_cut=up|down` 时 B 路对应方向被中继丢弃）；
3. B 路验证通过后提升为当前路径，后续正文与回执经 B；确认后**在文件收完前**切断路 A；
4. B 路不通（探测超时）→ 报告失败，文件由路 A 传到结束；
5. 服务端收齐后在**同一上传流**上回送 JSON 回执。
6. 带 `seed` 且校验通过的成功演练会**登记为差量基准**（返回 `baseline_id`）。

## 差量演练过程（`mode=delta`）

请求给出：`baseline_drill_id`（基准演练号）、`seed`、`size`（原样例参数，须与基准一致）、
`rewrite_blocks`（至多 4 个 64 KiB 块下标）、可选的 `corrupt_baseline_blocks`
（模拟基准**读出坏字节**的块）。

1. 客户端只发 `JSON 头`（不发正文），经**原路 A** 的真实 QUIC 流到达服务端；
2. 服务端对照目标**逐块核对基准文件**：每块只读一次（`max_reads_per_block=1`），
   比对基准登记的分块 SHA-256；被 `corrupt_baseline_blocks` 指定的块在这一读里
   返回坏字节。需要改写的块 + 读出坏字节的块 = **补块计划**；
3. 服务端在同一上传流上回 `repair-plan`，客户端**只补发计划中的块**，末尾 FIN；
4. 服务端把补块打回组装镜像、计算整份 SHA-256。**与客户端目标 SHA-256 一致才**
   保存为新成品（并登记为新的基准）；**不一致则保留基准、不留新成品**，并删除临时镜像；
5. 回执在同一上传流返回。

组装只用「当前读出的块 + 正在组装的块」两块内存，**正文缓存峰值 ≤ 256 KiB**
（`body_cache_limit_bytes`）。整个差量演练只连 relay A，B 路包数为 0。

## API

- `POST /api/drill` — `mode=full`（整份+换路）或 `mode=delta`（差量，同下）。
  参数：`size`、`chunk_size`、`pace_ms`、`backup_cut`（`none|up|down`）、
  `probe_timeout_ms`、`settle_ms`、`seed`、`rewrite_blocks`、`baseline_drill_id`、
  `corrupt_baseline_blocks`。
- `POST /api/drill/delta` — 差量上传（固定原路 A）。参数：`baseline_drill_id`、`seed`、
  `size`、`rewrite_blocks`、`corrupt_baseline_blocks`、`pace_ms`、`overall_timeout_s`。
- `GET /api/baselines` — 已登记的可做差量基准列表（seed/size/块大小/块数/分块 SHA-256）。
- `GET /api/paths` — 两路转发的实时计数与断流状态。
- `GET /api/health` — 健康检查（含差量参数：块大小、缓存上限、最多改写块数）。

整份返回要点：`switch_result`、`packets`、`bytes_received_when_path_a_closed`、
`file.sha256_match`、`connection`、`body_bytes_via`、`baseline_id`、`timeline`。

差量返回要点：

| 字段 | 含义 |
| --- | --- |
| `status` / `target.sha256_match` | 是否成功、组装结果与客户端目标是否一致 |
| `delta_plan.client_sent_blocks` | 客户端实际补发的块（= 服务端计划） |
| `delta_plan.unchanged_blocks_reused` | 复用基准的块数 |
| `baseline_read.bytes_read` | **基准实读字节数** |
| `baseline_read.blocks_read` / `corrupt_blocks` | 读过的块数 / 读出坏字节的块 |
| `assembly.body_cache_peak_bytes` | **组装正文缓存峰值**（上限 262144） |
| `quic.target_body_bytes_received` | **QUIC 流实收的正文字节数** |
| `comparison.path_packets` | 两路包数（差量应 `B=0`） |
| `target.saved_to` / `saved` | 成品落盘位置 / 是否保存 |

## 结构

```
app/
  main.py         FastAPI 入口（/docs、两种演练、/api/baselines）
  core.py         整份演练编排 + 共享 QUIC 监听与两路中继；差量入口
  quic_parts.py   整份演练的 QUIC 协议（路径登记/提升）；按 ALPN 分流差量
  relay.py        UDP 转发中继，支持单向断流与包计数
  delta_core.py   差量演练编排：计划协商、仅补块、核对、落盘/回滚
  delta_proto.py  差量演练的 QUIC 客户端协议
  assembler.py    基准单遍核对 + 补块组装 + SHA 校验（缓存 ≤ 256 KiB）
  delta.py        基准登记表（落盘 manifest）、差量会话状态与回执
  sample.py       64 KiB 块模型：seed 可复现内容、改写块、分块哈希
  wire.py         补块记录的分帧格式（增量解析）
  certs.py        启动时生成自签名证书
tests/            单元 + 端到端（真实 QUIC）
```

说明：aioquic 暂无客户端主动换路的公开 API，整份演练使用了其 RFC 9000 路径管理机制
的内部接口（`_network_paths`，代码中有标注），语义与真实 QUIC 连接迁移一致。
