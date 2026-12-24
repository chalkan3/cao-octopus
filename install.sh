#!/usr/bin/env bash
set -euo pipefail

readonly CAO_VERSION="2.6.0"
readonly REPOSITORY_URL="https://github.com/chalkan3/cao-octopus.git"
readonly RAW_BASE="https://raw.githubusercontent.com/chalkan3/cao-octopus/main"

CAO_API_URL="${CAO_API_URL:-http://127.0.0.1:9889}"

fail() {
  printf 'cao-octopus installer: %s\n' "$*" >&2
  exit 1
}

for command in uv curl python3 git mktemp; do
  command -v "$command" >/dev/null 2>&1 || fail "required command not found: $command"
done

python3 - <<'PY' || fail "Python 3.11 or newer is required"
import sys
raise SystemExit(0 if sys.version_info >= (3, 11) else 1)
PY

if ! curl -fsS --max-time 3 "${CAO_API_URL%/}/health" >/dev/null; then
  fail "CAO is not responding at ${CAO_API_URL}; start cao-server first"
fi

printf 'Installing cao-octopus from %s...\n' "$REPOSITORY_URL"
uv tool install --reinstall "cli-agent-orchestrator==${CAO_VERSION}" \
  --with "cao-octopus @ git+${REPOSITORY_URL}"

PROFILE_HELPER=""
SCRIPT_SOURCE="${BASH_SOURCE[0]}"
if [[ -f "$SCRIPT_SOURCE" && "$SCRIPT_SOURCE" != "/dev/stdin" ]]; then
  SCRIPT_DIR="$(cd -- "$(dirname -- "$SCRIPT_SOURCE")" && pwd)"
  if [[ -f "$SCRIPT_DIR/scripts/configure_profiles.py" ]]; then
    PROFILE_HELPER="$SCRIPT_DIR/scripts/configure_profiles.py"
  fi
fi

if [[ -z "$PROFILE_HELPER" ]]; then
  PROFILE_HELPER="$(mktemp "${TMPDIR:-/tmp}/cao-octopus-profiles.XXXXXX")"
  trap 'rm -f "$PROFILE_HELPER"' EXIT
  curl -fsSL "${RAW_BASE}/scripts/configure_profiles.py" \
    -o "$PROFILE_HELPER"
fi

python3 "$PROFILE_HELPER" "$CAO_API_URL"

cat <<EOF

cao-octopus is installed and the CAO profiles are configured.
Restart cao-server to load the plugin, then start new agents to load the updated profiles.
EOF
