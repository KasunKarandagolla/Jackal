#!/usr/bin/env bash
# Constrained Docker execution harness for Hosted Collector V4 (0.1 vCPU, 256 MiB RAM,
# disk-backed bind mount — NOT RAM-backed tmpfs!) plus optional tc netem shaping.
set -euo pipefail

BIN_LINUX="${1:?usage: $0 <path-to-linux-jackal-collector-bin> <work-dir>}"
WORK_DIR="${2:?usage: $0 <path-to-linux-jackal-collector-bin> <work-dir>}"
DISK_DIR="${WORK_DIR}/disk_data"
mkdir -p "${DISK_DIR}"
chmod 777 "${DISK_DIR}"

IMAGE_TAG="jackal-v4-local-constrained:test"
cat > "${WORK_DIR}/Dockerfile.run" << 'EOF'
FROM debian:bookworm-slim
WORKDIR /app
COPY jackal-collector /app/jackal-collector
RUN chmod +x /app/jackal-collector
USER 65534:65534
ENV PORT=8080 DATA_DIR=/data
EXPOSE 8080
CMD ["/app/jackal-collector"]
EOF
cp "${BIN_LINUX}" "${WORK_DIR}/jackal-collector"
docker build -q -t "${IMAGE_TAG}" -f "${WORK_DIR}/Dockerfile.run" "${WORK_DIR}"

STATUS_TOK="local-status-token-01234567890123456789"
DATA_TOK="local-data-token-0123456789012345678901"

docker rm -f jackal-v4-soak >/dev/null 2>&1 || true
docker run -d --name jackal-v4-soak \
  --cpus="0.1" \
  --memory="256m" \
  --memory-swap="256m" \
  --mount type=bind,source="${DISK_DIR}",target=/data \
  -p 127.0.0.1:18080:8080 \
  -e PORT=8080 \
  -e DATA_DIR=/data \
  -e STATUS_TOKEN="${STATUS_TOK}" \
  -e DATA_TOKEN="${DATA_TOK}" \
  -e ENABLE_DATA_API=1 \
  -e ENABLE_LOAD_TEST=0 \
  -e ENABLE_CONTINUOUS=0 \
  "${IMAGE_TAG}" >/dev/null

sleep 2
echo "=== /health ==="
curl -sf http://127.0.0.1:18080/health; echo ""
echo "=== /v4/status ==="
curl -sf -H "Authorization: Bearer ${DATA_TOK}" http://127.0.0.1:18080/v4/status; echo ""
echo "=== cgroup stats ==="
docker stats --no-stream --format '{{json .}}' jackal-v4-soak
echo "=== container cgroup limits ==="
docker exec jackal-v4-soak sh -c 'cat /sys/fs/cgroup/cpu.max /sys/fs/cgroup/memory.max /sys/fs/cgroup/memory.current /sys/fs/cgroup/cpu.stat 2>/dev/null || true'
echo "=== disk backing check (must NOT be tmpfs) ==="
docker exec jackal-v4-soak sh -c 'df -Th /data'
docker rm -f jackal-v4-soak >/dev/null
