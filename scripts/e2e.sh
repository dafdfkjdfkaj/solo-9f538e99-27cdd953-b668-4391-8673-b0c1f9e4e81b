#!/usr/bin/env bash
# 端到端验证：换路成功 + 备用路单向断流（两个方向）+ 差量上传（原路 A）。
# 用法: scripts/e2e.sh [base_url]
set -euo pipefail
BASE="${1:-http://127.0.0.1:8000}"

run() {
  local cut="$1"
  echo "================ backup_cut=${cut} ================"
  curl -s -X POST "${BASE}/api/drill" \
    -H 'Content-Type: application/json' \
    -d "{\"size\":1000000,\"seed\":42,\"backup_cut\":\"${cut}\"}" \
  | python3 -c "
import json, sys
r = json.load(sys.stdin)
print(' switch_result :', r['switch_result'])
print(' reason        :', r['switch_reason'])
c = r['connection']
print(' odcid c==s    :', c['original_destination_connection_id_client'] == c['original_destination_connection_id_server'],
      '(', c['original_destination_connection_id_client'], ')')
print(' stream_id     :', c['upload_stream_id'], ' migrated:', c['client_migrated_to_backup_path'],
      ' end path c/s:', c['client_active_path_at_end'], '/', c['server_active_path_at_end'])
print(' A closed      :', r['path_a_closed'], ' bytes_then:', r['bytes_received_when_path_a_closed'])
print(' body via      :', r['body_bytes_via'])
print(' pkts path A   :', r['packets']['path_a'])
print(' pkts path B   :', r['packets']['path_b'])
print(' endpoint rx   :', r['endpoint_packets_received'])
print(' sha256 match  :', r['file']['sha256_match'], r['file']['sha256_received'])
print(' baseline_id   :', r.get('baseline_id'))
"
}

delta() {
  local rewrite="$1"
  local corrupt="$2"
  echo "================ delta: rewrite=${rewrite} corrupt_read=${corrupt} ================"
  # 先做一次 1 MiB 的整份演练，拿基准号
  local bid
  bid=$(curl -s -X POST "${BASE}/api/drill" \
    -H 'Content-Type: application/json' \
    -d '{"mode":"full","size":1048576,"seed":1234,"chunk_size":64000,"pace_ms":1,"backup_cut":"none"}' \
    | python3 -c "import json,sys; print(json.load(sys.stdin)['baseline_id'])")
  echo " baseline_drill_id: ${bid}"
  curl -s -X POST "${BASE}/api/drill/delta" \
    -H 'Content-Type: application/json' \
    -d "{\"baseline_drill_id\":\"${bid}\",\"seed\":1234,\"size\":1048576,\"rewrite_blocks\":[${rewrite}],\"corrupt_baseline_blocks\":[${corrupt}]}" \
  | python3 -c "
import json, sys
r = json.load(sys.stdin)
print(' status        :', r['status'], '-', r['reason'])
print(' target sha    :', r['target']['sha256_match'], r['target']['sha256_assembled'])
print(' plan sent     :', r['delta_plan']['client_sent_blocks'], '(reused', r['delta_plan']['unchanged_blocks_reused'], 'blocks)')
print(' baseline read :', r['baseline_read']['bytes_read'], 'bytes,', r['baseline_read']['blocks_read'], 'blocks, corrupt', r['baseline_read']['corrupt_blocks'])
print(' cache peak    :', r['assembly']['body_cache_peak_bytes'], '/', r['assembly']['body_cache_limit_bytes'], 'B')
print(' quic body recv:', r['quic']['target_body_bytes_received'], 'bytes')
print(' path packets  :', r['comparison']['path_packets'])
print(' saved         :', r['target']['saved_to'])
assert r['status'] == 'success' and r['target']['sha256_match'], 'delta drill failed'
assert r['quic']['target_body_bytes_received'] == 2 * 65536, 'expected exactly 2 blocks of body'
assert r['comparison']['path_packets']['B'] == 0, 'delta drill must stay on path A'
"
}

run none   # 换路成功
run up     # 备用路 客户端→服务端 断流 -> 换路失败，原路传完
run down   # 备用路 服务端→客户端 断流 -> 换路失败，原路传完
delta 5 11 # 改写块 5 + 基准读坏块 11 -> 只传这两块
