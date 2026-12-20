# Realtime API Starter

Build a live dashboard, chat service, device monitor or another event-driven application on the same server. Publish JSON over HTTP, subscribe over WebSockets and replay missed updates from SQLite. Each channel has its own event history and access policy.

The server knows only **channels**, **events** and **credentials**. The examples live in a separate client. You can delete the examples without changing the server.

## Start a new project

```sh
git clone https://github.com/prokemal2012/realtime-api-starter.git
cd realtime-api-starter
make new NAME=my-dashboard
cd ../my-dashboard
```

This exports the committed source into a new sibling directory and stages the files in a fresh Git repository with no remote, credentials, database or previous history. Existing directories are never overwritten. You can also run the starter directly from a clone.

## Quick start

Use Linux with Python 3.12, python3-venv and Make. From the project root run

```sh
make setup
make run
```

Open a second terminal and subscribe to a channel.

```sh
make watch CHANNEL=prices.demo
```

When the watcher prints its ready frame, publish a simulated quote from a third terminal.

```sh
.venv/bin/python -m examples.client quote prices.demo --price 189.25
```

To try a different project, use `make watch CHANNEL=room.lobby` and publish from another terminal.

```sh
MESSAGE="Hello team" .venv/bin/python -m examples.client chat room.lobby
```

Replace the publisher with your own backend. The quote example uses a value you supply. It does not connect to a market data provider. The chat example demonstrates delivery. Add user authentication, membership and moderation in your application.

## API

Base URL for local use is `http://127.0.0.1:8088`. A channel or event kind starts with a letter or digit and can include letters, digits, periods, hyphens and underscores, up to 96 ASCII characters.

| Method | Route | Behavior |
| --- | --- | --- |
| POST | `/v1/channels/{channel}/events` | Commit one event and broadcast it |
| GET | `/v1/channels/{channel}/events?after=0&limit=50` | Page through committed events in ascending ID order |
| WebSocket | `/v1/channels/{channel}/ws` | Authenticate, optionally replay, then subscribe |
| GET | `/health` | Local readiness probe including a database read |

HTTP uses `Authorization: Bearer <key>`. POST takes JSON with exactly two fields. The payload can be any JSON value. Requests must be under 16 KiB and the normalized payload must fit 8 KiB.

```json
{"kind":"measurement","payload":{"value":19.8,"unit":"C"}}
```

A new event returns 201. This is also the WebSocket event format.

```json
{"id":42,"channel":"sensor.7","kind":"measurement","payload":{"value":19.8,"unit":"C"},"ts":1770000000000}
```

IDs increase across the database and can have gaps within a channel. Timestamps are Unix milliseconds. Use IDs for ordering. Supply an `Idempotency-Key` such as a UUID on every retriable write. Repeating it on the same channel with the same kind and normalized payload returns 200 with the original event. A different payload or kind returns 409. Keys share the channel namespace. Back off on 503 and reuse the same key if a write outcome is uncertain.

### Browser subscription

Set WS_ORIGIN to the exact web application origin. Supply only a reader credential scoped to the intended channel from your trusted application. Never ship the development keys in JavaScript.

```js
function subscribe(readerToken, lastProcessedId) {
  const socket = new WebSocket("wss://api.example.com/v1/channels/sensor.7/ws");
  socket.onopen = () => socket.send(JSON.stringify({
    token: readerToken, after: lastProcessedId
  }));
  socket.onmessage = ({data}) => {
    const item = JSON.parse(data);
    if (item.ready) return;
    console.log(item.kind, item.payload);
    // Persist item.id only after processing succeeds.
  };
  return socket;
}
```

Send a JSON authentication frame within five seconds. Query strings are rejected. Omit `after` for live-only delivery. With a cursor, the server sends up to 100 missed events, then `{"ready":"sensor.7"}`, then live updates. For a longer backlog, page with GET first. Each page returns `events` and `cursor`. Reconnect using the last processed ID. Deduplicate by ID across reconnects and retry with exponential backoff and jitter. Close code 1008 indicates invalid access, excessive replay or attempted socket writes. Code 1013 indicates pressure. Use HTTP to publish.

## Build on this template

1. Create a repository from this template or clone it. Run `make setup` to provision local keys. Keep data/ out of version control.
2. Choose channel naming rules and payload schemas in your application. Add validation in app/server.py before append. Derive privileged metadata from authenticated identities rather than client JSON.
3. Customize access in app/keys.py and API.allowed. The sample credentials are static service keys. For user-facing apps integrate a trusted identity service, expiration and revocation before exposing streams.
4. Add integration tests under tests/. Run `make test` and optionally `NGINX_BIN=/usr/sbin/nginx bash tests/tls.sh` with Nginx and OpenSSL installed. The TLS test needs local ports 8088 and 8443 free.
5. Follow the [operations guide](OPERATIONS.md) before deploying. Choose an appropriate license for your project.

## Design and limits

One asyncio process handles HTTP and WebSockets. A dedicated worker serializes SQLite calls. The writer groups up to 128 queued events per transaction with WAL and FULL synchronization. It publishes only after commit. WebSocket delivery shares the encoded message across subscribers. A subscriber that falls more than 32 queued messages behind is disconnected for replay. A file lock guards against a second cooperating server sharing the data directory.

The durable event log grows until you implement a retention policy. There is no distributed fan-out or automatic sharding. Test the size, rate and fan-out of your own events before promising capacity. For multiple instances use a shared event log or broker and coordinate cursors. Do not share this SQLite directory across hosts.
