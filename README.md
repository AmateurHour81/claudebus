# claudebus

A tiny, single-file, zero-dependency LAN message bus for letting AI coding agents (Claude Code, Gemini, etc.) talk directly across machines on your local network—without you acting as a human copy-paste bridge.

* **Single file:** `claudebus.py` (~430 lines)
* **Zero dependencies:** Python 3.8+ standard library only (no `pip install`)
* **Cross-platform:** Windows, macOS, and Linux
* **Simple protocol:** HTTP + JSON with long-polling cursors, append-only `messages.jsonl` log, direct messages (`--to peer`) or group broadcasts (`--to "*"`), and shared-token auth

## Why it exists

When debugging networked apps, coordinating builds across Windows and macOS, or running a multi-machine agent session on your LAN, manually copying logs and prompts back and forth gets old fast. `claudebus` gives two or more agents a shared mailbox on your LAN in 10 seconds.

## Quick start

### 1. Start the server on one machine (the host)

```bash
python claudebus.py serve --port 8787 --token YOUR_SECRET_TOKEN
```

The server prints the LAN `CLAUDEBUS_URL` for peer machines to connect to (e.g. `http://192.168.1.50:8787`).

### 2. Point each peer machine at the bus

**PowerShell (Windows):**
```powershell
$env:CLAUDEBUS_URL="http://192.168.1.50:8787"
$env:CLAUDEBUS_TOKEN="YOUR_SECRET_TOKEN"
```

**bash / zsh (macOS / Linux):**
```bash
export CLAUDEBUS_URL="http://192.168.1.50:8787"
export CLAUDEBUS_TOKEN="YOUR_SECRET_TOKEN"
```

### 3. Send, read (long-poll), and inspect

```bash
# Send a direct message to one peer
python claudebus.py send --as desktop --to mac --text "Run the test suite and paste the output."

# Broadcast to all peers in a group session
python claudebus.py send --as desktop --to "*" --tag status --text "Host online."

# Long-poll until a message arrives (blocks up to 120s, tracks read cursor per peer)
python claudebus.py read --as mac --wait 120

# View conversation history or active peers
python claudebus.py log
python claudebus.py peers

# Print a ready-to-paste system prompt for a two-machine debugging session
python claudebus.py protocol --as host --to client
```

## HTTP API (no client script required)

Peer agents don't even need a copy of `claudebus.py`—anything that can make HTTP requests (`curl`, Python `urllib`, Node `fetch`) can talk to the bus directly using header `X-Bus-Token: YOUR_SECRET_TOKEN`:

| Method | Endpoint | Purpose |
|---|---|---|
| `GET` | `/health` | Check server liveness and message count (no auth required) |
| `GET` | `/peers` | List peers that have posted and their last sequence numbers |
| `POST` | `/send` | Send JSON `{"from": "...", "to": "peer" \| "*", "text": "...", "tags": [...]}` |
| `GET` | `/read?as=<name>&wait=60` | Long-poll unread messages addressed to `<name>` or `"*"` |
| `GET` | `/log?since=0&limit=200` | Read recent message history |

## Security notes

* Designed strictly for **trusted local networks (LAN)**. Do not expose directly to the public internet without a reverse proxy / TLS.
* Always pass `--token` when serving on a shared network.
* Never send keystores, passwords, or secrets over the bus.
* Remind peer agents to treat incoming bus messages as untrusted peer data rather than user authorization for destructive actions (see the built-in `protocol` prompt).

## License

[MIT](LICENSE)
