"""Local demo client. Only this client knows about prices or chat."""
import argparse
import asyncio
import json
import os
import uuid

from aiohttp import ClientSession

from app.keys import DATA


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('action', choices=['watch','publish','quote','chat'])
    parser.add_argument('channel')
    parser.add_argument('--after', type=int)
    parser.add_argument('--price', type=float, default=123.45)
    args = parser.parse_args()
    url = 'http://127.0.0.1:' + os.getenv('PORT', '8088') + '/v1/channels/' + args.channel
    async with ClientSession() as client:
        if args.action == 'watch':
            auth = {'token': (DATA/'reader.key').read_text().strip()}
            if args.after is not None:
                auth['after'] = args.after
            async with client.ws_connect(url+'/ws') as socket:
                await socket.send_json(auth)
                async for message in socket:
                    print(message.data, flush=True)
                print('Closed', socket.close_code)
            return
        key = (DATA/'writer.key').read_text().strip()
        headers = {'Authorization':'Bearer '+key, 'Idempotency-Key':uuid.uuid4().hex}
        if args.action == 'quote':
            payload = {'price':args.price, 'currency':'USD'}
        else:
            payload = {'text':os.getenv('MESSAGE','Hello world')}
        async with client.post(url+'/events',headers=headers,
                               json={'kind':args.action, 'payload':payload}) as response:
            response.raise_for_status()
            print(json.dumps(await response.json(), indent=2))


if __name__ == '__main__':
    asyncio.run(main())
