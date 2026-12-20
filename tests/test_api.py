import asyncio
import tempfile
from pathlib import Path
from unittest import IsolatedAsyncioTestCase

from aiohttp import WSServerHandshakeError
from aiohttp.test_utils import TestClient, TestServer

from app.keys import create
from app.server import create_app

BASE = '/v1/channels/alpha'


class Integration(IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name)
        create(self.path, ['alpha', 'beta'])
        self.writer = (self.path/'writer.key').read_text().strip()
        self.reader = (self.path/'reader.key').read_text().strip()
        await self.start()

    async def start(self):
        self.client = TestClient(TestServer(create_app(self.path, limit=2)))
        await self.client.start_server()
        self.addAsyncCleanup(self.client.close)

    async def post(self, value, key=None, channel='alpha', token=None):
        headers = {'Authorization': 'Bearer ' + (token or self.writer)}
        if key is not None:
            headers['Idempotency-Key'] = key
        return await self.client.post(f'/v1/channels/{channel}/events', headers=headers,
                                      json={'kind': 'test', 'payload': value})

    async def subscribe(self, **auth):
        ws = await self.client.ws_connect(BASE+'/ws')
        await ws.send_json({'token': self.reader, **auth})
        return ws

    async def test_permissions(self):
        self.assertEqual((await self.client.get('/health')).status, 200)
        self.assertEqual((await self.client.get(BASE+'/events')).status, 401)
        self.assertEqual((await self.post(1, token=self.reader)).status, 403)
        self.assertEqual((await self.post(1, channel='secret')).status, 401)
        self.assertEqual((await self.post('x'*8193)).status, 400)
        self.assertEqual((await self.post('x'*20000)).status, 413)

    async def test_retry_race(self):
        replies = await asyncio.gather(*(self.post({'v': 1}, 'abc') for _ in range(32)))
        self.assertEqual(sorted(r.status for r in replies), [200]*31+[201])
        self.assertEqual((await self.post(2, 'abc')).status, 409)
        self.assertEqual((await self.post(2, 'abc', 'beta')).status, 201)

    async def test_fanout_and_isolation(self):
        sockets = [await self.subscribe() for _ in range(2)]
        for ws in sockets:
            self.assertEqual(await ws.receive_json(timeout=2), {'ready':'alpha'})
        with self.assertRaises(WSServerHandshakeError) as error:
            await self.subscribe()
        self.assertEqual(error.exception.status, 503)
        await self.post('ignored', channel='beta')
        await self.post('first','once')
        await self.post('first','once')
        await self.post('second')
        for ws in sockets:
            for value in ('first','second'):
                self.assertEqual((await ws.receive_json(timeout=2))['payload'], value)
            await ws.close()

    async def test_replay_after_restart(self):
        first = await (await self.post('first')).json()
        second = await (await self.post('second')).json()
        await self.client.close()
        await self.start()
        ws = await self.subscribe(after=first['id'])
        self.assertEqual(await ws.receive_json(timeout=2), second)
        self.assertEqual(await ws.receive_json(timeout=2), {'ready':'alpha'})
        await ws.close()

    async def test_pagination(self):
        await asyncio.gather(*(self.post(i) for i in range(101)))
        ws = await self.subscribe(after=0)
        self.assertEqual((await ws.receive(timeout=2)).data, 1008)
        headers = {'Authorization':'Bearer ' + self.reader}
        page = await (await self.client.get(BASE+'/events?limit=100', headers=headers)).json()
        self.assertEqual(len(page['events']), 100)
        ws = await self.subscribe(after=page['cursor'])
        self.assertGreater((await ws.receive_json(timeout=2))['id'], page['cursor'])
        await ws.close()

    async def test_handshake(self):
        for url, origin in [(BASE+'/ws?token=no',None),(BASE+'/ws','https://other.example')]:
            with self.assertRaises(WSServerHandshakeError):
                await self.client.ws_connect(url, origin=origin)
        ws = await self.subscribe(token='invalid')
        self.assertEqual((await ws.receive(timeout=2)).data, 1008)
        ws = await self.subscribe()
        await ws.receive_json(timeout=2)
        await ws.send_str('publish')
        self.assertEqual((await ws.receive(timeout=2)).data, 1008)

    async def test_online_backup(self):
        import sqlite3
        from contextlib import closing
        from app.backup import backup
        await self.post('stored')
        path = backup(self.path/'events.db', self.path/'copies')
        await self.post('later')
        with closing(sqlite3.connect(path)) as restored:
            self.assertEqual(restored.execute('select count(*) from events').fetchone()[0], 1)
