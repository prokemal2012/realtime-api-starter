"""Serialize SQLite work on a dedicated thread. Publish only committed rows."""
import asyncio
import fcntl
import json
import logging
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor


class Busy(Exception):
    pass


class Store:
    def __init__(self, path, notify):
        self.path = path
        self.notify = notify
        self.worker = ThreadPoolExecutor(max_workers=1)
        self.pending = asyncio.Queue(512)
        self.readers = 0

    def open(self):
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.lock = self.path.with_suffix('.lock').open('a')
        fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        self.db = sqlite3.connect(self.path, timeout=1)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=FULL;
            PRAGMA trusted_schema=OFF;
            PRAGMA cache_size=-32768;
            CREATE TABLE IF NOT EXISTS events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                channel TEXT NOT NULL,
                kind TEXT NOT NULL,
                payload TEXT NOT NULL,
                ts INTEGER NOT NULL,
                request_key TEXT,
                UNIQUE(channel, request_key)
            );
            CREATE INDEX IF NOT EXISTS timeline ON events(channel, id);
        """)

    async def call(self, fn, *args):
        return await asyncio.get_running_loop().run_in_executor(self.worker, fn, *args)

    @staticmethod
    def decode(row):
        return dict(row, payload=json.loads(row['payload']))

    def page(self, channel, after, limit):
        rows = self.db.execute(
            'SELECT id,channel,kind,payload,ts FROM events WHERE channel=? '
            'AND id>? ORDER BY id LIMIT ?', (channel, after, limit))
        return [self.decode(row) for row in rows]

    async def read(self, *args):
        if self.readers >= 128:
            raise Busy
        self.readers += 1
        try:
            return await self.call(self.page, *args)
        finally:
            self.readers -= 1

    def commit(self, jobs):
        result = []
        with self.db:
            for channel, kind, payload, key, _ in jobs:
                row = self.db.execute(
                    'INSERT INTO events(channel,kind,payload,ts,request_key) '
                    'VALUES(?,?,?,?,?) ON CONFLICT(channel,request_key) DO NOTHING '
                    'RETURNING id,channel,kind,payload,ts',
                    (channel, kind, payload, time.time_ns() // 1_000_000, key)).fetchone()
                status = 201
                if row is None:
                    row = self.db.execute(
                        'SELECT id,channel,kind,payload,ts FROM events '
                        'WHERE channel=? AND request_key=?', (channel, key)).fetchone()
                    status = 200 if (row['kind'], row['payload']) == (kind, payload) else 409
                result.append((status, self.decode(row)))
        return result

    async def append(self, *values):
        future = asyncio.get_running_loop().create_future()
        try:
            self.pending.put_nowait((*values, future))
        except asyncio.QueueFull:
            raise Busy
        return await future

    async def writer(self):
        while True:
            batch = [await self.pending.get()]
            while len(batch) < 128 and not self.pending.empty():
                batch.append(self.pending.get_nowait())
            try:
                results = await self.call(self.commit, batch)
            except Exception:
                logging.exception("SQLite batch failed")
                results = [(503, None)] * len(batch)
            for job, result in zip(batch, results):
                status, event = result
                if status == 201:
                    self.notify(event)
                future = job[-1]
                if not future.done():
                    future.set_result(result)
                self.pending.task_done()

    async def close(self):
        await self.pending.join()
        await self.call(self.db.close)
        self.worker.shutdown()
        self.lock.close()
