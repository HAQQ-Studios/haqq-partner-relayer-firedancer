# HAQQ Partner Relayer (Firedancer)

Lightweight sidecar and single-file Firedancer `v26.11.1` patch ([`firedancer/haqq-tpu-hold.patch`](firedancer/haqq-tpu-hold.patch)) that connects a Firedancer validator to `partner-txn-router`.

- **How it works:** The patch modifies only `src/disco/dedup/fd_dedup_tile.c` to mirror verified non-vote, non-bundle, non-`txsend` transactions (legacy, v0, and 4096-byte v1 / SIMD-0385) into a lock-free shared-memory ring (`/dev/shm/haqq-fd-tpu`). The sidecar streams them immediately to `partner-txn-router` (`0` ms delay, optional `REVSHARE_ADDRESS` metadata).
- **Fail-safe hold:** While connected to `partner-txn-router`, Firedancer holds mirrored transactions for `PACKET_DELAY_MS` (default `30` ms) before releasing them to `resolv`/`pack`. On clean shutdown, or as soon as the sidecar detects a router disconnect (up to ~15 s for a connection that drops silently), the hold drops to `0` ms; if the sidecar crashes (`SIGKILL`), Firedancer automatically reverts to `0` ms bypass after 2 seconds.
- **Zero Firedancer config changes:** No `config.toml`, topology, or seccomp edits are needed. Votes, Jito bundles, `txsend` traffic, and duplicates are never held or mirrored.
- **Stock behaviour until connected:** Until the sidecar is running and connected, the patched Firedancer behaves exactly like stock Firedancer: nothing is mirrored and nothing is held.

## Prerequisites

- **Linux x86_64** running **Firedancer `v26.11.1`**. The patch is for that exact version: re-apply it each time you upgrade Firedancer, and check with HAQQ before using it on another version.
- `solana-keygen`, or Firedancer's own `firedancer keys` command (the setup script uses whichever it finds).
- To build the sidecar: Rust via [rustup](https://rustup.rs) (the pinned `1.98.1` toolchain installs automatically) and `sudo apt install -y protobuf-compiler clang make`.
- The sidecar must run as **Firedancer's configured user** (the `user = "..."` line in your Firedancer `config.toml`), or a member of its primary group, to access `/dev/shm/haqq-fd-tpu` (`0660`).

## Quick Start

### 1. Get this repo and Firedancer `v26.11.1` side by side

```shell
git clone https://github.com/HAQQ-Studios/haqq-partner-relayer-firedancer.git
git clone --branch v26.11.1 --depth 1 https://github.com/firedancer-io/firedancer.git
```

### 2. Patch and build Firedancer

```shell
cd firedancer
git apply ../haqq-partner-relayer-firedancer/firedancer/haqq-tpu-hold.patch
./deps.sh
make -j firedancer   # binary: ./build/firedancer
sudo ./build/firedancer configure init hugetlbfs --config <your-config.toml>
```

The patch adds ~20 MiB to the `dedup` tile; the `configure` step reserves the extra huge pages.

Point your Firedancer service at the new `build/firedancer` (or copy it over your current binary) and restart Firedancer as you normally would. Its log should include:

```text
haqq_shm: initialized /dev/shm/haqq-fd-tpu (epoch=2, capacity=4096)
```

`epoch=2` is the first start; the number goes up by 2 on each Firedancer restart.

### 3. Generate the sidecar keypair and config

No RSA keys are needed for Firedancer, only a Solana Ed25519 keypair:

```shell
cd ../haqq-partner-relayer-firedancer
./scripts/init-partner-router-config.sh
# without solana-keygen, and firedancer not on PATH:
# FIREDANCER_BIN=../firedancer/build/firedancer ./scripts/init-partner-router-config.sh
```

Send the printed `relayer_pubkey` to HAQQ to get allowlisted and receive your assigned `PARTNER_ROUTER_URL`.

### 4. Edit `config/firedancer.env`

```shell
PARTNER_ROUTER_URL=https://<assigned-router-host>:443
PARTNER_ROUTER_PROTOCOL=block-engine
PARTNER_ROUTER_FORWARD_ALL=true
PACKET_DELAY_MS=30
# Optional: Solana wallet for daily SOL revshare payouts
REVSHARE_ADDRESS=<your-solana-wallet-pubkey>
```

No inbound firewall ports are needed; the sidecar only opens outbound gRPC connections to `PARTNER_ROUTER_URL`.

### 5. Build and start the sidecar

Run exactly one copy (systemd **or** Docker, not both): two sidecars would fight over the hold delay.

**Option A: systemd (recommended)**

The unit runs as `sol`. If your Firedancer `config.toml` sets a different `user`, change `User=`/`Group=` in `packaging/systemd/haqq-partner-relayer-firedancer.service` and the `sol:sol` below to match.

```shell
make build
sudo install -d -m 0750 /etc/haqq-partner-relayer/solana
sudo install -m 0600 config/firedancer.env /etc/haqq-partner-relayer/firedancer.env
sudo install -m 0600 config/solana/id.json /etc/haqq-partner-relayer/solana/id.json
sudo chown -R sol:sol /etc/haqq-partner-relayer
sudo install -m 0755 target/release/haqq-partner-relayer-firedancer /usr/local/bin/
sudo install -m 0644 packaging/systemd/haqq-partner-relayer-firedancer.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now haqq-partner-relayer-firedancer
```

**Option B: Docker Compose (Linux)**

`docker-compose.yaml` already sets `network_mode: host`, `ipc: host`, and `/dev/shm:/dev/shm`:

```shell
docker compose up -d --build
```

**Option C: foreground, for a quick test**

Run as Firedancer's configured user:

```shell
make build
set -a && . ./config/firedancer.env && set +a
./target/release/haqq-partner-relayer-firedancer
```

## Verify It's Working

```shell
curl -fsS http://127.0.0.1:11227/health
curl -fsS http://127.0.0.1:11227/status
```

- `/health` returns `200 ok` only when both `/dev/shm/haqq-fd-tpu` is attached and `partner-txn-router` is connected (`503 unhealthy` otherwise).
- `/status` returns JSON showing `healthy`, `shm_attached`, `partner_router_connected`, `packet_delay_ms`, `packets_forwarded`, `packets_dropped_channel`, and `shm_overruns`.
- Check logs via `journalctl -u haqq-partner-relayer-firedancer -f` (systemd) or `docker compose logs -f` (Docker).

## Key Environment Variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `PARTNER_ROUTER_URL` | — | Assigned partner-router gRPC URL (`https://` for TLS). |
| `PARTNER_ROUTER_AUTH_SERVICE_URL` | `PARTNER_ROUTER_URL` | Optional separate auth endpoint. |
| `PARTNER_ROUTER_PROTOCOL` | `block-engine` | `block-engine` (recommended) or `haqq`. |
| `PARTNER_ROUTER_FORWARD_ALL` | `true` | Stream all non-vote, non-OFAC transactions to the router. |
| `REVSHARE_ADDRESS` | unset | Optional Solana wallet pubkey for daily SOL payouts. |
| `PACKET_DELAY_MS` | `30` | TPU hold delay in ms while connected (`0..=100`; `0` = mirror-only without hold). |
| `FIREDANCER_SHM_PATH` | `/dev/shm/haqq-fd-tpu` | SHM ring path created by `haqq-tpu-hold.patch`. |
| `KEYPAIR_PATH` | required | Ed25519 identity keypair file (`config/solana/id.json` in the env example; overridden by systemd/Docker). |
| `OFAC_ADDRESSES` | unset | Optional space-separated static-key OFAC blocklist. |
| `WEBSERVER_BIND_ADDR` | `127.0.0.1:11227` | Local diagnostics HTTP address. |

## Build & Release Commands

```shell
make build         # build target/release/haqq-partner-relayer-firedancer
make test          # run workspace tests
make package       # build dist/haqq-partner-relayer-firedancer-v<ver>-linux-<arch>.tar.gz + SHA256SUMS
make check-public  # verify no runtime keys or secrets are present
make docker        # build local Docker image
```

## Troubleshooting

- **`Permission denied` opening `/dev/shm/haqq-fd-tpu`:** Run the sidecar as Firedancer's configured user (or a user in its primary group). The SHM ring is created with mode `0660` owned by Firedancer's configured user.
- **`waiting for Firedancer SHM`:** Confirm Firedancer was built with `firedancer/haqq-tpu-hold.patch` and logs `haqq_shm: initialized /dev/shm/haqq-fd-tpu`.
- **`permission denied` during partner-router auth:** Your `relayer_pubkey` is not allowlisted yet, or `KEYPAIR_PATH` points to a different keypair.
- **Restarting Firedancer while the sidecar is running:** Safe — the sidecar detects `producer_epoch` bumps and SHM file replacement automatically.

## Security & Attribution

Keep `config/firedancer.env` and `config/solana/id.json` private (see [security.md](security.md)). Partner-router gRPC client derived from [Jito Relayer](https://github.com/jito-foundation/jito-relayer) (Apache-2.0); see [NOTICE](NOTICE).
