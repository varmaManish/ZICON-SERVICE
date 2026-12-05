import asyncio
import json
import websockets


async def test_stream() -> None:
    uri = "ws://127.0.0.1:8001/ws/market"
    async with websockets.connect(uri) as ws:
        print("WELCOME:", await ws.recv())

        await ws.send(
            json.dumps(
                {
                    "action": "subscribe",
                    "symbols": ["BTCUSDT", "ETHUSDT"],
                    "timeframes": ["1s", "1m"],
                }
            )
        )

        for _ in range(8):
            msg = json.loads(await ws.recv())
            print(msg["type"].upper(), msg.get("data") or msg)


if __name__ == "__main__":
    asyncio.run(test_stream())