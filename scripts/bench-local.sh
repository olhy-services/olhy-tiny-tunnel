#!/usr/bin/env bash
# Mede a publicação do Tiny Tunnel num broker local novo para cada modo de
# fsync. Cliente e servidor rodam na mesma máquina (loopback). Resultado em
# colunas: modo, tamanho do valor, publicadores, mensagens por requisição,
# rodada, msg/s, p50 ms e p99 ms (latência por requisição).
# Uso: scripts/bench-local.sh   (a partir da raiz do repositório)
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
BIN=$WORK/tinytunnel
(cd "$ROOT" && go build -trimpath -o "$BIN" ./cmd/tinytunnel)
PORT=${PORT:-18090}
export TINYTUNNEL_URL=http://127.0.0.1:$PORT

echo "modo valor_bytes publicadores lote rodada msg_s p50_ms p99_ms"
for mode in interval always; do
  DATA=$WORK/data-$mode
  "$BIN" serve -addr 127.0.0.1:$PORT -data-dir "$DATA" -fsync "$mode" >/dev/null 2>&1 &
  PID=$!
  for _ in $(seq 1 50); do curl -sf "$TINYTUNNEL_URL/healthz" >/dev/null && break; sleep 0.1; done
  "$BIN" topics create bench --partitions 4 >/dev/null
  "$BIN" bench bench -n 2000 -c 16 >/dev/null # aquecimento
  for cfg in "256 1 1" "256 16 1" "256 64 1" "4096 16 1" "256 16 100" "4096 16 100"; do
    set -- $cfg
    # Mensagens por rodada: o bastante para durar alguns segundos.
    if [ "$3" -gt 1 ]; then N=200000; elif [ "$mode" = always ] && [ "$2" = 1 ]; then N=3000; else N=20000; fi
    for rep in 1 2 3; do
      "$BIN" bench bench -n "$N" -size "$1" -c "$2" -batch "$3" --json |
        python3 -c "import json,sys; r=json.load(sys.stdin); print('$mode', $1, $2, $3, $rep, round(r['messages_per_second']), r['p50_ms'], r['p99_ms'])"
    done
  done
  kill "$PID"
  wait "$PID" 2>/dev/null || true
done
