#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

version="$(awk -F'"' '/^\[workspace\.package\]/{in_pkg=1;next} /^\[/{in_pkg=0} in_pkg && /^version = /{print $2; exit}' Cargo.toml)"
arch="$(uname -m)"
os="$(uname -s | tr '[:upper:]' '[:lower:]')"
bundle="haqq-partner-relayer-firedancer-v${version}-${os}-${arch}"
dist_dir="${repo_root}/dist"
stage_dir="${dist_dir}/${bundle}"
target_dir="${CARGO_TARGET_DIR:-${repo_root}/target}"

if [[ "${SKIP_BUILD:-0}" != "1" ]]; then
  if command -v protoc >/dev/null 2>&1 && [[ -z "${PROTOC:-}" ]]; then
    export PROTOC="$(command -v protoc)"
  fi
  cargo build --release --bin haqq-partner-relayer-firedancer
fi

bin_path="${target_dir}/release/haqq-partner-relayer-firedancer"
if [[ ! -x "$bin_path" ]]; then
  echo "missing release binary: ${bin_path}" >&2
  exit 1
fi

rm -rf "$stage_dir"
mkdir -p \
  "$stage_dir/bin" \
  "$stage_dir/config" \
  "$stage_dir/firedancer" \
  "$stage_dir/packaging/systemd" \
  "$stage_dir/scripts"

install -m 0755 "$bin_path" "$stage_dir/bin/"
install -m 0644 firedancer/haqq-tpu-hold.patch "$stage_dir/firedancer/"
install -m 0644 config/firedancer.env.example "$stage_dir/config/"
install -m 0644 packaging/systemd/haqq-partner-relayer-firedancer.service "$stage_dir/packaging/systemd/"
install -m 0755 scripts/init-partner-router-config.sh "$stage_dir/scripts/"
install -m 0644 README.md LICENSE.txt NOTICE security.md "$stage_dir/"

(
  cd "$stage_dir"
  sha256sum \
    bin/haqq-partner-relayer-firedancer \
    firedancer/haqq-tpu-hold.patch > SHA256SUMS
)

tar -C "$dist_dir" -czf "${dist_dir}/${bundle}.tar.gz" "$bundle"

(
  cd "$dist_dir"
  sha256sum "${bundle}.tar.gz" > SHA256SUMS
)

rm -rf "$stage_dir"
echo "packaged ${dist_dir}/${bundle}.tar.gz"
cat "${dist_dir}/SHA256SUMS"
