# hookway

[![CI](https://github.com/ii2d/hookway/actions/workflows/ci.yml/badge.svg)](https://github.com/ii2d/hookway/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/ii2d/hookway)](https://github.com/ii2d/hookway/releases)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A minimalist, single-binary Rust webhook relay for private scripts that don't have public internet access.

Any script in any language can open a temporary public path, survive **Cloudflare Tunnel**'s 100s timeout for >1 hour waits, queue incoming requests across disconnects in **memory** or **SQLite**, and optionally send synchronous HTTP responses back to callers.

## Features

- **Minimalist API**:
  - `GET /` (SSE) → auto-generates a random `{id}` and streams `ready` + `webhook` events
  - `GET /{id}` (with `X-Token`, `Authorization: Bearer <token>`, `?listen=true`, SSE, or WebSocket) → create/reconnect & long-poll, SSE, or WebSocket
  - `POST|PUT|PATCH|DELETE /{id}` (or plain `GET /{id}` without a token, `?listen=true`, SSE, or WebSocket) → public webhook endpoint (also supports `/{id}/{subpath}`)
  - `POST /{id}/ack` → optional manual acknowledgement (`?ack=manual`)
  - `POST /{id}/reply` → optional synchronous HTTP reply (`?sync=true` or `X-Hookway-Sync: true`)
- **Cloudflare Tunnel Safe**:
  - Long-polling caps at `55s` (`204 No Content` on timeout so scripts loop seamlessly)
  - SSE & WebSocket send `25s` keepalive heartbeats
- **Configurable Storage & Auto-Cleanup**:
  - `--storage memory` (default) or `--storage sqlite:///data/hookway.db`
  - Channels have no TTL expiry by default; old request data is auto-cleaned via `REQUEST_TTL` (default `24h`) and `CLEANUP_INTERVAL` (default `60s`)

## Installation

### Docker (Recommended for self-hosting)

```bash
# In-memory
docker run --rm -p 8080:8080 ghcr.io/ii2d/hookway --token my-secret

# SQLite-backed (persists across restarts)
docker run -d --name hookway -p 8080:8080 \
  -v hookway-data:/data \
  ghcr.io/ii2d/hookway --storage sqlite:///data/hookway.db --token my-secret
```

### Prebuilt Binary (Linux / macOS)

```bash
curl -fsSL https://github.com/ii2d/hookway/releases/latest/download/install.sh | sh
```

Or download an archive directly from [GitHub Releases](https://github.com/ii2d/hookway/releases).

### Cargo

```bash
# Prebuilt binary via cargo-binstall
cargo binstall hookway

# Or compile from source
cargo install --git https://github.com/ii2d/hookway
```

## Quick Start

Start the server with `--token` (or `TOKEN` env var) so only your scripts can create and listen on tunnels:

```bash
# In-memory
cargo run -- --bind 0.0.0.0:8080 --token my-secret

# SQLite-backed (survives restarts & client disconnects)
cargo run -- --storage sqlite:///tmp/hookway.db --token my-secret --request-ttl 24h
```

> If `--token` / `TOKEN` is omitted (e.g. for local testing or behind a private network), no token is required; use `Accept: text/event-stream`, WebSocket, or `?listen=true` on `GET /{id}` to listen.

### 1. Listen on a Channel (`GET /{id}`)

Choose any channel ID (e.g. `my-hook`) and connect directly via SSE, WebSocket, or long-poll:

```bash
# Listen via SSE
curl -N -H "Accept: text/event-stream" -H "X-Token: my-secret" http://localhost:8080/my-hook
```

In another terminal, send a webhook to that path:

```bash
curl -X POST http://localhost:8080/my-hook -d '{"event":"paid"}'
```

Your listener receives:
```text
id: 1
event: webhook
data: {"seq":1,"request_id":"...","channel_id":"my-hook","method":"POST","path":"/","headers":{...},"body":"{\"event\":\"paid\"}","body_encoding":"utf8","received_at":...}
```

If your connection drops, reconnect to `GET /my-hook` with the same `X-Token` to resume and flush any queued requests.

### 2. Auto-Generate a Random Channel (`GET /`)

If you don't want to pick an ID yourself, open an SSE stream on `/` and let `hookway` generate a random `{id}`:

```bash
curl -N -H "Accept: text/event-stream" -H "X-Token: my-secret" http://localhost:8080/
```

It immediately emits:
```text
event: ready
data: {"id":"aB3xK9mPqR1z","url":"http://localhost:8080/aB3xK9mPqR1z"}
```

### 3. Bash Long-Poll Loop (`curl`, zero dependencies)

```bash
ID="my-job-$(openssl rand -hex 6)"
TOKEN="my-secret" # same token configured on the server via --token
echo "Send callbacks to: http://localhost:8080/$ID"

while true; do
  RESP=$(curl -s -w "\n%{http_code}" -H "X-Token: $TOKEN" "http://localhost:8080/$ID?timeout=55")
  CODE=$(echo "$RESP" | tail -n1)
  BODY=$(echo "$RESP" | sed '$d')
  if [ "$CODE" = "200" ]; then
    echo "Received: $BODY"
    # process callback...
  fi
done
```

### 4. Python Example (Long-Poll)

```python
import os, uuid, requests

BASE = "http://localhost:8080"
CHANNEL_ID = uuid.uuid4().hex[:12]
TOKEN = os.environ.get("HOOKWAY_TOKEN", "my-secret")  # same token as server --token

print(f"Webhook URL: {BASE}/{CHANNEL_ID}")

while True:
    r = requests.get(
        f"{BASE}/{CHANNEL_ID}",
        headers={"X-Token": TOKEN},
        params={"timeout": 55},
        timeout=65,
    )
    if r.status_code == 200:
        for req in r.json()["requests"]:
            print("Got webhook:", req["method"], req["path"], req["body"])
```

### 5. Manual Ack (`?ack=manual`)

```bash
# Fetch without auto-deleting from queue
curl -H "X-Token: $TOKEN" "http://localhost:8080/$ID?ack=manual"

# Acknowledge after processing
curl -X POST -H "X-Token: $TOKEN" -H "Content-Type: application/json" \
  -d '{"up_to_seq": 1}' "http://localhost:8080/$ID/ack"
```

### 6. Synchronous Reply (`?sync=true`)

External caller waits for your private script's response:
```bash
curl "http://localhost:8080/$ID?sync=true" -d '{"hello":"world"}'
```

Your script replies:
```bash
curl -X POST -H "X-Token: $TOKEN" -H "Content-Type: application/json" \
  -d '{"request_id":"...","status":200,"body":"ok from private script"}' \
  "http://localhost:8080/$ID/reply"
```

## Configuration

All options can be set via CLI flags or environment variables:

| Flag | Env Var | Default | Description |
| :--- | :--- | :--- | :--- |
| `--bind` | `BIND` | `0.0.0.0:8080` | Listen address |
| `--base-url` | `BASE_URL` | *(from `Host`)* | Public base URL for `ready` event |
| `--storage` | `STORAGE` | `memory` | `memory` or `sqlite:///path/to/hookway.db` |
| `--token` | `TOKEN` | *(none)* | Optional server token required to create/listen on tunnels |
| `--request-ttl` | `REQUEST_TTL` | `24h` | Auto-clean request data older than this (`0s`/`never` disables) |
| `--channel-ttl` | `CHANNEL_TTL` | `none` | Optional idle channel expiry (`none` = no expiry) |
| `--cleanup-interval` | `CLEANUP_INTERVAL` | `60s` | Background cleanup sweep interval |
| `--max-queue-per-channel` | `MAX_QUEUE_PER_CHANNEL` | `100` | Max queued requests per channel |
| `--max-body-bytes` | `MAX_BODY_BYTES` | `1048576` | Max incoming body size (1MB) |
| `--max-poll-timeout-secs` | `MAX_POLL_TIMEOUT_SECS` | `55` | Max long-poll wait (Cloudflare-safe) |
| `--heartbeat-secs` | `HEARTBEAT_SECS` | `25` | SSE/WebSocket keepalive interval |
| `--sync-reply-timeout-secs` | `SYNC_REPLY_TIMEOUT_SECS` | `30` | Sync reply wait timeout |
| `--rate-limit-per-minute` | `RATE_LIMIT_PER_MINUTE` | `120` | Per-IP rate limit (`0` disables) |

## License

MIT
