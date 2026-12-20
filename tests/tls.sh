#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")/.."
w=$(mktemp -d)
export DATA_DIR="$w/state"
pids=()
function cleanup(){
  for p in "${pids[@]}";do kill "$p" 2>/dev/null || true;done
  wait || true
  rm -rf -- "$w"
}
trap cleanup EXIT
.venv/bin/python -m app.keys
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes \
  -keyout "$w/key" -out "$w/cert" -subj /CN=localhost -addext subjectAltName=DNS:localhost -days 1
cat >"$w/nginx.conf" <<'CONFIG'
daemon off;
master_process off;
pid nginx.pid;
error_log stderr warn;
events {}
http {
 access_log off;
 client_body_temp_path body;
 proxy_temp_path proxy;
 fastcgi_temp_path fcgi;
 uwsgi_temp_path uwsgi;
 scgi_temp_path scgi;
CONFIG
sed -e 's/listen 443/listen 127.0.0.1:8443/' -e 's|/etc/letsencrypt/live/api.example.com/fullchain.pem|cert|' -e 's|/etc/letsencrypt/live/api.example.com/privkey.pem|key|' deploy/nginx.conf >>"$w/nginx.conf"
echo '}' >>"$w/nginx.conf"
.venv/bin/python -m app.server &
pids+=("$!")
"${NGINX_BIN:-nginx}" -p "$w/" -c nginx.conf -e stderr &
pids+=("$!")
sleep 1
for p in "${pids[@]}";do kill -0 "$p";done
.venv/bin/python - <<'PY'
import ssl,asyncio,aiohttp
from app.keys import DATA

async def run():
    ctx=ssl.create_default_context(cafile=str(DATA.parent/'cert'))
    url='https://localhost:8443/v1/channels/test'
    async with aiohttp.ClientSession() as c:
        async with c.ws_connect(url+'/ws',ssl=ctx) as ws:
            await ws.send_json({'token':(DATA/'reader.key').read_text().strip()})
            assert await ws.receive_json(timeout=3)=={'ready':'test'}
            headers={'Authorization':'Bearer '+(DATA/'writer.key').read_text().strip()}
            async with c.post(url+'/events',ssl=ctx,headers=headers,json={'kind':'demo','payload':42}) as r:
                assert r.status==201
                assert await r.json()==await ws.receive_json(timeout=3)
    print('PASS HTTPS to WSS delivery through Nginx')

asyncio.run(run())
PY
