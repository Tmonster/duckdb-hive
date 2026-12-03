#!/usr/bin/env bash
# Runs beeline in the HiveServer2 container of scripts/hive_interop/docker-compose.yml, with its arguments, and prints
# the rows as tab separated values without a header: beeline.sh -e 'SELECT ...' or beeline.sh -f /interop/...
set -euo pipefail
script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
exec docker compose -f "$script_dir/docker-compose.yml" exec -T hiveserver2 \
	beeline -u jdbc:hive2://localhost:10000/ --silent=true --showHeader=false --outputformat=tsv2 "$@"
