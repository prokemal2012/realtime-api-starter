# Operations

## Configuration

| Environment | Default | Purpose |
| --- | --- | --- |
| DATA_DIR | data | Local SQLite database and access policy |
| BIND_HOST | 127.0.0.1 | Keep private behind Nginx |
| PORT | 8088 | HTTP and WebSocket listener |
| WS_ORIGIN | http://localhost:8787 | Exact accepted browser origin |
| WS_LIMIT | 1000 | Concurrent socket admission limit |

The server also permits native clients without an Origin. Every subscriber still needs a key. Development setup creates reader.key and writer.key with 256 random bits each. The service loads only access.json, which maps SHA-256 hex digests of the tokens without trailing newlines to policies. For example, replace each placeholder with its own digest.

```json
{
  "<reader digest>": {"channels":["sensor.7"],"write":false},
  "<publisher digest>": {"channels":["sensor.7","sensor.8"],"write":true}
}
```

A writer can also read. A literal * in the channel list grants all channels. The generated development keys have wildcard scope. Issue separate production keys in a protected directory using DATA_DIR and python -m app.keys. Restrict their policies, store plaintext keys in a secret manager and install only access.json on the host. Restart after changes to reload policy and terminate old sessions. Rotate on compromise. Do not log credentials or authentication frames.

## Dedicated Linux deployment

1. Install the reviewed app/ directory and requirements.lock under /opt/realtime-api. Use a root-owned, readable project directory. Create a Python 3.12 virtual environment in /opt/realtime-api/.venv and install the lock file. Keep the code and interpreter unwritable by the service.
2. Install deploy/realtime.service under /etc/systemd/system. Set WS_ORIGIN in /etc/realtime-api.env. Leave BIND_HOST private. Install the production access.json at /etc/realtime-api/access.json as root with mode 0600. The unit uses LoadCredential to pass this file to the dynamic service user. Run systemctl daemon-reload and systemctl enable --now realtime.service. Check journalctl -u realtime.service and curl http://127.0.0.1:8088/health.
3. Set your hostname and certificate paths in deploy/nginx.conf, include it inside the Nginx http block, verify with nginx -t and reload. Automate renewal, restrict public traffic to HTTPS, and confirm that /health is private. Review the per-IP limits for clients behind NAT. Configure trusted proxies explicitly if another load balancer is present.
4. Monitor disk, WAL size, service restarts, memory pressure, response latency and socket disconnects. The example unit caps the app at 1.6 GB. Nginx and the operating system need their own budget. This is a starting configuration, not a verified 2 GB capacity guarantee. Test real load and graceful shutdown on the target host. CI runs the Python integration tests. The sample systemd deployment needs staging validation.

## Backup and restore

Use make backup for a local online snapshot. On the server use the installed interpreter with DATA_DIR set to the state directory and appropriate permissions. app.backup uses SQLite's backup API, verifies integrity and publishes a new file under backups/. Schedule snapshots, enforce retention and replicate encrypted copies off the host. Protect access policies separately. Snapshots include application data and idempotency keys.

To restore, stop traffic and the process. Preserve the original database, WAL and SHM together. Stage the chosen snapshot as events.db in a clean directory alongside the intended access policy. Run SQLite integrity_check, confirm ownership and restrictive modes, then switch state directories while stopped. Start and verify health, known events and channel permissions. Restore the original directory if verification fails. Consumers may have cursors beyond a restored snapshot. Reset them and reconcile events before resuming publication.
