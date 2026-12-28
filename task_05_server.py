"""An aiohttp server with independent fast and slow routes."""

import argparse
import asyncio

from aiohttp import web

SLOW_DELAY = web.AppKey("slow_delay", float)


async def index(_request):
    return web.Response(text="Hello, World!")


async def slow(request):
    await asyncio.sleep(request.app[SLOW_DELAY])
    return web.Response(text="Operation completed")


def create_app(slow_delay: float = 5) -> web.Application:
    app = web.Application()
    app[SLOW_DELAY] = slow_delay
    app.router.add_get("/", index)
    app.router.add_get("/slow", slow)
    return app


def main():
    parser = argparse.ArgumentParser(description="Асинхронний HTTP-сервер.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    args = parser.parse_args()
    if not 0 <= args.port <= 65535:
        parser.error("Порт має бути в діапазоні 0–65535.")
    web.run_app(create_app(), host=args.host, port=args.port)


if __name__ == "__main__":
    main()
