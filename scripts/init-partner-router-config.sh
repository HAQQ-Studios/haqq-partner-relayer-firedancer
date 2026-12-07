#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

mkdir -p config/solana
umask 077

# Keypair tool: solana-keygen if installed, otherwise Firedancer's own
# `keys` command (set FIREDANCER_BIN=/path/to/firedancer if it is not on PATH).
fd_bin="${FIREDANCER_BIN:-$(command -v firedancer || true)}"
if command -v solana-keygen >/dev/null 2>&1; then
  keygen_new() { solana-keygen new --no-bip39-passphrase --silent --outfile "$1"; }
  keygen_pubkey() { solana-keygen pubkey "$1"; }
elif [[ -n "$fd_bin" && -x "$fd_bin" ]]; then
  keygen_new() { "$fd_bin" keys new "$1" >/dev/null 2>&1; }
  keygen_pubkey() { "$fd_bin" keys pubkey "$1" 2>/dev/null; }
else
  echo "need solana-keygen, or FIREDANCER_BIN=/path/to/firedancer (e.g. FIREDANCER_BIN=~/firedancer/build/firedancer $0)" >&2
  exit 1
fi

if [[ ! -f config/firedancer.env ]]; then
  cp config/firedancer.env.example config/firedancer.env
  chmod 600 config/firedancer.env
  echo "created config/firedancer.env"
fi

if [[ ! -f config/solana/id.json ]]; then
  keygen_new config/solana/id.json
  chmod 600 config/solana/id.json
  echo "created config/solana/id.json"
fi

pubkey="$(keygen_pubkey config/solana/id.json)"
echo "relayer_pubkey=${pubkey}"
echo "send this pubkey to the partner-router operator for allowlisting"
