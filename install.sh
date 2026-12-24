#!/usr/bin/env bash
set -euo pipefail

readonly CAO_VERSION="2.6.0"
readonly REPOSITORY_URL="https://github.com/chalkan3/cao-octopus.git"
readonly RAW_BASE="https://raw.githubusercontent.com/chalkan3/cao-octopus/main"
CAO_API_URL="${CAO_API_URL:-http://127.0.0.1:9889}"

if [[ -t 1 && -z "${NO_COLOR:-}" ]]; then
  COLOR_BOLD=$'\033[1m'
  COLOR_CYAN=$'\033[1;36m'
  COLOR_GREEN=$'\033[1;32m'
  COLOR_RED=$'\033[1;31m'
  COLOR_RESET=$'\033[0m'
else
  COLOR_BOLD=""
  COLOR_CYAN=""
  COLOR_GREEN=""
  COLOR_RED=""
  COLOR_RESET=""
fi
readonly COLOR_BOLD COLOR_CYAN COLOR_GREEN COLOR_RED COLOR_RESET

banner() {
  printf '\n%s%s%s\n' "$COLOR_CYAN" "CAO OCTOPUS" "$COLOR_RESET"
  printf '%s\n\n' "Install the plugin and configure your CAO agent profiles."
}

step() {
  printf '\n%s[%s]%s %s\n' "$COLOR_BOLD" "$1" "$COLOR_RESET" "$2"
}

success() {
  printf '  %s[OK]%s %s\n' "$COLOR_GREEN" "$COLOR_RESET" "$1"
}

fail() {
  printf '\n  %s[ERROR]%s %s\n\n' "$COLOR_RED" "$COLOR_RESET" "$*" >&2
  exit 1
}

banner
step "1/3" "Checking prerequisites"

for command in uv curl python3 git mktemp; do
  if ! command -v "$command" >/dev/null 2>&1; then
    fail "required command not found: $command"
  fi
done

python3 - <<'PY' || fail "Python 3.11 or newer is required"
import sys
raise SystemExit(0 if sys.version_info >= (3, 11) else 1)
PY
success "Required commands found; $(python3 --version)"

if ! curl -fsS --max-time 3 "${CAO_API_URL%/}/health" >/dev/null; then
  fail "CAO is not responding at ${CAO_API_URL}; start cao-server first"
fi
success "CAO API is responding at ${CAO_API_URL}"

step "2/3" "Installing CAO ${CAO_VERSION} and cao-octopus"
if ! uv tool install --quiet --reinstall \
  "cli-agent-orchestrator==${CAO_VERSION}" \
  --with "cao-octopus @ git+${REPOSITORY_URL}"; then
  fail "uv could not install CAO and cao-octopus; review the error above"
fi
success "Python packages installed"

PROFILE_HELPER=""
SCRIPT_SOURCE="${BASH_SOURCE[0]:-}"
if [[ -n "$SCRIPT_SOURCE" &&
  -f "$SCRIPT_SOURCE" &&
  "$SCRIPT_SOURCE" != "/dev/stdin" ]]; then
  SCRIPT_DIR="$(cd -- "$(dirname -- "$SCRIPT_SOURCE")" && pwd)"
  if [[ -f "$SCRIPT_DIR/scripts/configure_profiles.py" ]]; then
    PROFILE_HELPER="$SCRIPT_DIR/scripts/configure_profiles.py"
  fi
fi

step "3/3" "Configuring CAO agent profiles"
if [[ -z "$PROFILE_HELPER" ]]; then
  PROFILE_HELPER="$(mktemp "${TMPDIR:-/tmp}/cao-octopus-profiles.XXXXXX")"
  trap 'rm -f "$PROFILE_HELPER"' EXIT
  if ! curl -fsSL "${RAW_BASE}/scripts/configure_profiles.py" \
    -o "$PROFILE_HELPER"; then
    fail "could not download the CAO profile configurator"
  fi
fi

if ! python3 "$PROFILE_HELPER" "$CAO_API_URL"; then
  fail "could not configure CAO profiles; review the error above"
fi
success "Supervisor and developer profiles are ready"

printf '\n%sInstallation complete%s\n' "$COLOR_GREEN" "$COLOR_RESET"
printf '  Restart %scao-server%s to load the plugin.\n' \
  "$COLOR_BOLD" "$COLOR_RESET"
printf '  Start new agents to load the updated profiles.\n\n'
