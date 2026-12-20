"""Domain-neutral event API. Run one process per data directory."""
import asyncio
import contextlib
import json
import os
import re
import sqlite3
from collections import defaultdict
from pathlib import Path

from aiohttp import web, WSMsgType

from .keys import DATA, digest
from .store import Busy, Store

NAME = re.compile(r'[A-Za-z0-9][A-Za-z0-9._-]{0,95}')
MAX_ID = 2**63 - 1


def require(condition):
    if not condition:
        raise web.HTTPBadRequest()


def number(request, name, default, maximum):
    value = request.query.get(name, str(default))
    require(re.fullmatch('[0-9]{1,19}', value) and int(value) <= maximum)
    return int(value)


def encode(data):
    return json.dumps(data, separators=(',', ':'), sort_keys=True, allow_nan=False)


@web.middleware
async def errors(request, handler):
    try:
        return await handler(request)
    except web.HTTPException as exc:
        return web.json_response({'error': exc.reason}, status=exc.status)
    except (Busy, sqlite3.Error):
        return web.json_response({'error': 'unavailable'}, status=503,
                                 headers={'Retry-After': '1'})


class API:
    def __init__(self, directory, origin, limit):
        policy = Path(os.getenv('CREDENTIALS_DIRECTORY', directory)) / 'access.json'
        self.keys = json.loads(policy.read_text())
        for rights in self.keys.values():
            if not isinstance(rights['channels'], list) or type(rights['write']) is not bool:
                raise ValueError('Invalid access.json')
        self.origin = origin
        self.limit = limit
        self.sockets = set()
        self.groups = defaultdict(dict)
        self.store = Store(directory / 'events.db', self.notify)

    async def lifecycle(self, app):
        await self.store.call(self.store.open)
        task = asyncio.create_task(self.store.writer())
        try:
            yield
        finally:
            await self.store.close()
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    async def shutdown(self, app):
        await asyncio.gather(*(ws.close(code=1001) for ws in list(self.sockets)))

    def notify(self, event):
        listeners = self.groups.get(event['channel'])
        if not listeners:
            return
        # Serialize once per event. Disconnect lagging consumers for replay.
        item = (event['id'], encode(event))
        for socket, queue in list(listeners.items()):
            if queue.full():
                del listeners[socket]
                asyncio.create_task(socket.close(code=1013, message=b'resume from cursor'))
            else:
                queue.put_nowait(item)

    def allowed(self, token, channel, write=False):
        if not isinstance(token, str) or len(token) > 128:
            return False
        rights = self.keys.get(digest(token))
        return bool(rights and (not write or rights['write']) and
                    ('*' in rights['channels'] or channel in rights['channels']))

    async def events(self, request):
        channel = request.match_info['channel']
        require(NAME.fullmatch(channel))
        scheme, _, token = request.headers.get('Authorization', '').partition(' ')
        if scheme != 'Bearer' or not self.allowed(token, channel):
            raise web.HTTPUnauthorized()
        if request.method == 'GET':
            limit = number(request, 'limit', 50, 100)
            require(limit > 0)
            after = number(request, 'after', 0, MAX_ID)
            items = await self.store.read(channel, after, limit)
            return web.json_response({'events': items, 'cursor': items[-1]['id'] if items else after})
        if not self.allowed(token, channel, True):
            raise web.HTTPForbidden()
        if request.content_type != 'application/json':
            raise web.HTTPUnsupportedMediaType()
        key = request.headers.get('Idempotency-Key')
        require(key is None or NAME.fullmatch(key))
        try:
            data = json.loads(await request.read())
            require(isinstance(data, dict) and set(data) == {'kind', 'payload'})
            require(isinstance(data['kind'], str) and NAME.fullmatch(data['kind']))
            payload = encode(data['payload'])
            require(len(payload) <= 8192)
        except (ValueError, RecursionError):
            raise web.HTTPBadRequest()
        status, event = await self.store.append(channel, data['kind'], payload, key)
        if status == 409:
            raise web.HTTPConflict()
        if status == 503:
            raise Busy
        return web.json_response(event, status=status)

    async def stream(self, request):
        channel = request.match_info['channel']
        require(NAME.fullmatch(channel) and not request.query)
        if request.headers.get('Origin') not in (None, self.origin):
            raise web.HTTPForbidden()
        if len(self.sockets) >= self.limit:
            raise Busy
        ws = web.WebSocketResponse(heartbeat=20, max_msg_size=1024,
                                   compress=False, timeout=2)
        self.sockets.add(ws)
        try:
            await ws.prepare(request)
            await self.subscribe(channel, ws)
        except (TimeoutError, ConnectionError):
            await ws.close(code=1013)
        except (Busy, sqlite3.Error):
            await ws.close(code=1013)
        finally:
            self.sockets.discard(ws)
            if channel in self.groups:
                self.groups[channel].pop(ws, None)
                if not self.groups[channel]:
                    del self.groups[channel]
        return ws

    async def subscribe(self, channel, ws):
        message = await asyncio.wait_for(ws.receive(), 5)
        try:
            auth = json.loads(message.data) if message.type == WSMsgType.TEXT else None
            if not isinstance(auth, dict) or not self.allowed(auth.get('token'), channel):
                raise ValueError
            cursor = auth.get('after', 0)
            if type(cursor) is not int or not 0 <= cursor <= MAX_ID:
                raise ValueError
        except (ValueError, RecursionError):
            await ws.close(code=1008)
            return
        queue = asyncio.Queue(32)
        self.groups[channel][ws] = queue
        # Register before reading history. Discard overlapping notifications by ID.
        if 'after' in auth:
            rows = await self.store.read(channel, cursor, 101)
            if len(rows) > 100:
                await ws.close(code=1008, message=b'page HTTP history first')
                return
            for row in rows:
                await asyncio.wait_for(ws.send_str(encode(row)), 5)
                cursor = row['id']
        await ws.send_json({'ready': channel})
        reader = asyncio.create_task(ws.receive())
        try:
            while not ws.closed:
                pending = asyncio.create_task(queue.get())
                try:
                    await asyncio.wait([reader, pending], return_when=asyncio.FIRST_COMPLETED)
                    if reader.done():
                        if reader.result().type in (WSMsgType.TEXT, WSMsgType.BINARY):
                            await ws.close(code=1008)
                        return
                    seq, text = pending.result()
                    if seq > cursor:
                        await asyncio.wait_for(ws.send_str(text), 5)
                        cursor = seq
                finally:
                    pending.cancel()
        finally:
            reader.cancel()
            await asyncio.gather(reader, return_exceptions=True)

    async def health(self, request):
        await self.store.read('_health', 0, 1)
        return web.json_response({'status': 'ok'})


def create_app(directory=DATA, origin='http://localhost:8787', limit=1000):
    api = API(directory, origin, limit)
    app = web.Application(middlewares=[errors], client_max_size=16384)
    app.cleanup_ctx.append(api.lifecycle)
    app.on_shutdown.append(api.shutdown)
    app.router.add_get('/health', api.health)
    path = '/v1/channels/{channel}'
    app.router.add_get(path + '/events', api.events, allow_head=False)
    app.router.add_post(path + '/events', api.events)
    app.router.add_get(path + '/ws', api.stream, allow_head=False)
    return app


if __name__ == '__main__':
    os.umask(0o077)
    web.run_app(create_app(origin=os.getenv('WS_ORIGIN', 'http://localhost:8787'),
                           limit=int(os.getenv('WS_LIMIT', '1000'))),
                host=os.getenv('BIND_HOST', '127.0.0.1'), port=int(os.getenv('PORT', '8088')),
                access_log=None, shutdown_timeout=10)
