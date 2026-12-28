"""Fetch pages with aiohttp while reusing a session across a batch."""

import argparse
import asyncio

import aiohttp

HTTP_TIMEOUT = aiohttp.ClientTimeout(total=15)
ERROR_PREFIX = "Помилка HTTP · "


async def fetch_content(url: str, *, session: aiohttp.ClientSession | None = None) -> str:
    if session is None:
        async with aiohttp.ClientSession(timeout=HTTP_TIMEOUT) as own_session:
            return await fetch_content(url, session=own_session)

    try:
        async with session.get(url) as response:
            response.raise_for_status()
            return await response.text(errors="replace")
    except (aiohttp.ClientError, TimeoutError, LookupError, ValueError) as error:
        detail = str(error) or type(error).__name__
        return f"{ERROR_PREFIX}{url} · {detail}"


async def fetch_all(urls: list[str]) -> list[str]:
    async with aiohttp.ClientSession(timeout=HTTP_TIMEOUT) as session:
        return await asyncio.gather(*(fetch_content(url, session=session) for url in urls))


def cli() -> None:
    parser = argparse.ArgumentParser(description="Одночасні асинхронні HTTP-запити.")
    parser.add_argument("urls", nargs="+")
    urls = parser.parse_args().urls
    for url, content in zip(urls, asyncio.run(fetch_all(urls)), strict=True):
        print(f"{url}\n{content[:300]}\n")


if __name__ == "__main__":
    cli()
