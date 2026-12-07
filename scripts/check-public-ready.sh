#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

failed=0

fail() {
  echo "$1"
  failed=1
}

check_secret_absent_or_ignored() {
  local path="$1"
  if [[ ! -e "$path" ]]; then
    return
  fi
  if git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    if ! git check-ignore -q "$path"; then
      fail "runtime secret is not ignored by git: $path"
    fi
  else
    fail "runtime secret file exists locally: $path"
  fi
}

check_secret_absent_or_ignored config/firedancer.env
check_secret_absent_or_ignored config/solana/id.json

for required in \
  protos/haqq.proto \
  firedancer/haqq-tpu-hold.patch \
  config/firedancer.env.example \
  packaging/systemd/haqq-partner-relayer-firedancer.service; do
  if [[ ! -f "$required" ]]; then
    fail "missing: ${required}"
  fi
done

for proto in auth block_engine bundle packet shared; do
  if [[ ! -f "jito-protos/protos/${proto}.proto" ]]; then
    fail "missing: jito-protos/protos/${proto}.proto"
  fi
done

secret_pattern='BEGIN (RSA |EC |OPENSSH )?PRIVATE KEY|api[_-]?key[[:space:]]*=[[:space:]]*["'\'']?[A-Za-z0-9_./+:-]{12,}["'\'']?|(PARTNER_ROUTER_URL|PARTNER_ROUTER_AUTH_SERVICE_URL|BLOCK_ENGINE_URL|BLOCK_ENGINE_AUTH_SERVICE_URL)=https?://[^<[:space:]]+'

if command -v rg >/dev/null 2>&1; then
  if rg -n --hidden --glob '!.git/**' --glob '!target/**' --glob '!dist/**' --glob '!Cargo.lock' \
    --glob '!config/firedancer.env' \
    --glob '!config/firedancer.env.example' \
    --glob '!config/solana/*.json' \
    "$secret_pattern" .; then
    fail "potential secret material matched above; review before publishing"
  fi
else
  if find . \
    \( -path './.git' -o -path './target' -o -path './dist' \) -prune -o \
    -type f \
    ! -path './Cargo.lock' \
    ! -path './config/firedancer.env' \
    ! -path './config/firedancer.env.example' \
    ! -path './config/solana/*.json' \
    -print0 | xargs -0 -r grep -nE -- "$secret_pattern"; then
    fail "potential secret material matched above; review before publishing"
  fi
fi

if [[ "$failed" -ne 0 ]]; then
  exit 1
fi

echo "public readiness checks passed"
