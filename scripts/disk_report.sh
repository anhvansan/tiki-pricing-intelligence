#!/usr/bin/env bash
set -euo pipefail

# Safely read DATA_ROOT from .env without sourcing arbitrary secrets
DATA_ROOT_DEFAULT="/mnt/d/docker_data/tiki_intel"
if [[ -f ".env" ]]; then
  ENV_DATA_ROOT="$(grep -E '^DATA_ROOT=' .env | tail -n 1 | cut -d '=' -f2- | tr -d '"' | tr -d "'" | tr -d '\r' || true)"
  DATA_ROOT="${ENV_DATA_ROOT:-$DATA_ROOT_DEFAULT}"
else
  DATA_ROOT="${DATA_ROOT:-$DATA_ROOT_DEFAULT}"
fi

echo "=== 1. Disk Usage (WSL2 root ext4, C:, D:) ==="
df -h / /mnt/c /mnt/d

echo ""
echo "=== 2. Docker System Disk Usage ==="
docker system df

echo ""
echo "=== 3. DATA_ROOT Size (${DATA_ROOT}) ==="
if [[ -d "${DATA_ROOT}" ]]; then
  du -sh "${DATA_ROOT}"
  du -sh "${DATA_ROOT}"/* 2>/dev/null || true
else
  echo "DATA_ROOT not found: ${DATA_ROOT}"
fi

echo ""
echo "=== 4. Core Containers RAM Snapshot ==="
docker stats --no-stream --format "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}" || true
