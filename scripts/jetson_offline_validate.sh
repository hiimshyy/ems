#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 ]]; then
  printf 'Usage: %s OUTPUT_DIRECTORY [PYTHON_COMMAND]\n' "$0" >&2
  exit 2
fi

output_parent=$1
python_command=${2:-python3}
mkdir -p -- "$output_parent"
output_parent=$(cd -- "$output_parent" && pwd -P)
if [[ ! -w "$output_parent" ]]; then
  printf 'Output directory is not writable: %s\n' "$output_parent" >&2
  exit 2
fi
run_dir=$(mktemp -d -- "$output_parent/ems-ai-jetson-XXXXXXXX")

{
  printf 'captured_at_utc='; date -u '+%Y-%m-%dT%H:%M:%SZ'
  printf 'uname='; uname -a
  printf 'python='; "$python_command" --version 2>&1
  printf 'ems_ai_engine='; "$python_command" -c 'from importlib.metadata import version; print(version("ems-ai-engine"))'
  printf '\n/etc/os-release:\n'
  if [[ -r /etc/os-release ]]; then cat /etc/os-release; else printf 'unavailable\n'; fi
  printf '\n/etc/nv_tegra_release:\n'
  if [[ -r /etc/nv_tegra_release ]]; then cat /etc/nv_tegra_release; else printf 'unavailable\n'; fi
  printf '\nnvpmodel -q:\n'
  if command -v nvpmodel >/dev/null 2>&1; then nvpmodel -q || printf 'unavailable\n'; else printf 'unavailable\n'; fi
  printf '\nfree -h:\n'
  if command -v free >/dev/null 2>&1; then free -h; else printf 'unavailable\n'; fi
  printf '\ndf -h output directory:\n'
  df -h -- "$run_dir"
} > "$run_dir/environment.txt"

if "$python_command" -m ems_ai.cli smoke-test \
  --work-dir "$run_dir" \
  --start 2026-10-01T00:00:00Z \
  --steps 500 --copies 1 --max-records 1500 \
  --max-total-payload-bytes 1048576 --iterations 3 \
  > "$run_dir/smoke.json" 2> "$run_dir/smoke.stderr"; then
  printf 'Offline synthetic validation saved in %s\n' "$run_dir"
else
  code=$?
  printf 'Offline synthetic validation failed (exit %s); diagnostics saved in %s\n' "$code" "$run_dir" >&2
  exit "$code"
fi
