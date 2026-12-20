"""Make an online, integrity-checked snapshot without copying live WAL files."""
import os
import sqlite3
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from .keys import DATA


def backup(source, directory):
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    output = directory / f'events-{stamp}.db'
    with TemporaryDirectory(dir=directory) as temp:
        staging = Path(temp) / 'copy.db'
        with closing(sqlite3.connect(source.resolve().as_uri()+'?mode=ro', uri=True)) as db, \
                closing(sqlite3.connect(staging)) as copy:
            db.backup(copy, pages=256)
            copy.execute('PRAGMA journal_mode=DELETE')
            if copy.execute('PRAGMA integrity_check').fetchall() != [('ok',)]:
                raise RuntimeError('Integrity check failed')
            copy.execute('SELECT id,channel,payload FROM events LIMIT 0')
        os.link(staging, output)
    return output


if __name__ == '__main__':
    os.umask(0o077)
    print(backup(DATA/'events.db', DATA/'backups'))
