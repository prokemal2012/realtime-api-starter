"""Create opaque development credentials. Only digests are loaded by the server."""
import hashlib
import json
import os
import secrets
from pathlib import Path

DATA = Path(os.environ.get('DATA_DIR', 'data'))


def digest(token):
    return hashlib.sha256(token.encode()).hexdigest()


def create(directory, channels):
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    keys = {}
    for role in ('reader', 'writer'):
        token = secrets.token_urlsafe(32)
        with (directory / (role + '.key')).open('x') as f:
            f.write(token + '\n')
        keys[digest(token)] = {'channels': channels, 'write': role == 'writer'}
    with (directory / 'access.json').open('x') as f:
        json.dump(keys, f, indent=2)


if __name__ == '__main__':
    os.umask(0o077)
    create(DATA, ['*'])
    print(f'Created local credentials in {DATA}. Keep these files private.')
