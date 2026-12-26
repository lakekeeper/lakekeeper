#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

docker compose logs --no-color --no-log-prefix lakekeeper pg-vexec |
    docker compose exec -T jupyter python verify_logs.py
