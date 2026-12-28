"""Stream images into temporary files without blocking the event loop."""

import argparse
import asyncio
import os
import re
import tempfile
from pathlib import Path
from urllib.parse import unquote, urlsplit

import aiofiles
import aiohttp

IMAGE_TIMEOUT = aiohttp.ClientTimeout(total=30)


async def download_image(url: str, filename: str | Path, *,
                         session: aiohttp.ClientSession | None = None) -> Path:
    if session is None:
        async with aiohttp.ClientSession(timeout=IMAGE_TIMEOUT) as own_session:
            return await download_image(url, filename, session=own_session)

    destination = Path(filename)
    await asyncio.to_thread(destination.parent.mkdir, parents=True, exist_ok=True)
    async with session.get(url) as response:
        response.raise_for_status()
        if not response.content_type.startswith("image/"):
            raise ValueError(f"Відповідь не має типу image/* ({response.content_type}).")
        descriptor, name = tempfile.mkstemp(prefix=".image-", dir=destination.parent)
        os.close(descriptor)
        temporary = Path(name)
        try:
            async with aiofiles.open(temporary, "wb") as target:
                async for chunk in response.content.iter_chunked(64 * 1024):
                    await target.write(chunk)
            # Publish the completed file without overwriting an existing file.
            destination.hardlink_to(temporary)
        finally:
            temporary.unlink(missing_ok=True)
    return destination


async def main(downloads: list[tuple[str, str | Path]]) -> list[Path | Exception]:
    async with aiohttp.ClientSession(timeout=IMAGE_TIMEOUT) as session:
        tasks = [asyncio.create_task(download_image(url, path, session=session))
                 for url, path in downloads]
        return await asyncio.gather(*tasks, return_exceptions=True)


def cli():
    parser = argparse.ArgumentParser(description="Одночасне завантаження зображень.")
    parser.add_argument("urls", nargs="+")
    parser.add_argument("--out", type=Path, default=Path("images"))
    args = parser.parse_args()

    downloads = []
    for index, url in enumerate(args.urls, start=1):
        try:
            base = unquote(urlsplit(url).path.rsplit("/", 1)[-1])
        except ValueError:
            base = ""
        filename = re.sub(r"[^\w.-]+", "_", base).strip(".")[:90] or "image"
        downloads.append((url, args.out / f"{index:02d}-{filename}"))

    results = asyncio.run(main(downloads))
    for (url, _), result in zip(downloads, results, strict=True):
        print(f"{url} → {result}" if isinstance(result, Path) else f"{url} → помилка: {result}")
    return int(any(isinstance(result, Exception) for result in results))


if __name__ == "__main__":
    raise SystemExit(cli())
