#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

mkdir -p config/solana
umask 077

if [[ ! -f config/firedancer.env ]]; then
  cp config/firedancer.env.example config/firedancer.env
  chmod 600 config/firedancer.env
  echo "created config/firedancer.env"
fi

if [[ ! -f config/solana/id.json ]]; then
  if ! command -v solana-keygen >/dev/null 2>&1; then
    echo "solana-keygen is required to create config/solana/id.json" >&2
    exit 1
  fi
  solana-keygen new --no-bip39-passphrase --silent --outfile config/solana/id.json
  chmod 600 config/solana/id.json
  echo "created config/solana/id.json"
fi

if command -v solana-keygen >/dev/null 2>&1; then
  pubkey="$(solana-keygen pubkey config/solana/id.json)"
  echo "relayer_pubkey=${pubkey}"
  echo "send this pubkey to the partner-router operator for allowlisting"
fi
