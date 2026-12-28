"""Simulate independent page downloads."""

import argparse
import asyncio
import random


async def download_page(url: str) -> float:
    seconds = random.uniform(1, 5)
    await asyncio.sleep(seconds)
    print(f"{url} → {seconds:.2f} с")
    return seconds


async def main(urls: list[str]) -> list[float]:
    return await asyncio.gather(*(download_page(url) for url in urls))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Симуляція асинхронного завантаження.")
    parser.add_argument("urls", nargs="+")
    asyncio.run(main(parser.parse_args().urls))
