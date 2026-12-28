"""Measure five HTTP client strategies against the same local async service."""

import argparse
import asyncio
import math
import multiprocessing as mp
import queue
import threading
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor
from contextlib import contextmanager
from time import perf_counter
from urllib.request import urlopen

import aiohttp
from aiohttp import web

BODY = b"ok"
REQUEST_TIMEOUT = 15


@contextmanager
def local_service(delay):
    startup = queue.Queue()

    async def serve():
        async def respond(_request):
            await asyncio.sleep(delay)
            return web.Response(body=BODY)

        app = web.Application()
        app.router.add_get("/", respond)
        runner = web.AppRunner(app)
        stop = asyncio.Event()
        try:
            await runner.setup()
            site = web.TCPSite(runner, "127.0.0.1", 0)
            await site.start()
            port = runner.addresses[0][1]
            startup.put((f"http://127.0.0.1:{port}/", asyncio.get_running_loop(), stop))
            await stop.wait()
        finally:
            await runner.cleanup()

    def run_server():
        try:
            asyncio.run(serve())
        except Exception as error:
            startup.put(error)

    thread = threading.Thread(target=run_server, daemon=True)
    thread.start()
    state = startup.get(timeout=10)
    if isinstance(state, Exception):
        thread.join()
        raise state
    url, loop, stop = state
    try:
        yield url
    finally:
        loop.call_soon_threadsafe(stop.set)
        thread.join()


def synchronous_request(url):
    with urlopen(url, timeout=REQUEST_TIMEOUT) as response:
        if response.status != 200 or response.read() != BODY:
            raise RuntimeError("Некоректна HTTP-відповідь benchmark.")
    return 1


async def async_batch(url, count, workers):
    connector = aiohttp.TCPConnector(limit=workers, force_close=True)
    timeout = aiohttp.ClientTimeout(total=REQUEST_TIMEOUT)
    slots = asyncio.Semaphore(workers)
    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        async def request():
            async with slots, session.get(url) as response:
                response.raise_for_status()
                if await response.read() != BODY:
                    raise RuntimeError("Некоректна HTTP-відповідь benchmark.")
                return 1

        return sum(await asyncio.gather(*(request() for _ in range(count))))


def hybrid_worker(args):
    return asyncio.run(async_batch(*args))


def benchmark(url, count=500, workers=16):
    if count < 1 or workers < 1:
        raise ValueError("Кількість запитів та виконавців має бути додатною.")
    workers = min(count, workers)
    urls = [url] * count
    context = mp.get_context("spawn")
    processes = min(4, workers)
    counts, extra_counts = divmod(count, processes)
    limits, extra_limits = divmod(workers, processes)

    def threaded():
        with ThreadPoolExecutor(max_workers=workers) as pool:
            return sum(pool.map(synchronous_request, urls))

    def multiprocess():
        with ProcessPoolExecutor(max_workers=workers, mp_context=context) as pool:
            return sum(pool.map(synchronous_request, urls, chunksize=1))

    def hybrid():
        tasks = [(url, counts + (i < extra_counts), limits + (i < extra_limits))
                 for i in range(processes)]
        with ProcessPoolExecutor(max_workers=processes, mp_context=context) as pool:
            return sum(pool.map(hybrid_worker, tasks))

    modes = [
        ("Синхронний", lambda: sum(map(synchronous_request, urls))),
        ("Потоки", threaded),
        ("Процеси", multiprocess),
        ("AsyncIO", lambda: asyncio.run(async_batch(url, count, workers))),
        ("Процеси + AsyncIO", hybrid),
    ]
    results = []
    for mode, execute in modes:
        start = perf_counter()
        completed = execute()
        elapsed = perf_counter() - start
        if completed != count:
            raise RuntimeError(f"{mode}: завершено {completed} із {count}.")
        results.append((mode, completed, elapsed))
    return results


def main():
    parser = argparse.ArgumentParser(description="Порівняння п’яти режимів HTTP-запитів.")
    parser.add_argument("--requests", type=int, default=500)
    parser.add_argument("--workers", type=int, default=16)
    parser.add_argument("--delay", type=float, default=0.02, help="Затримка сервера, с")
    args = parser.parse_args()
    if min(args.requests, args.workers) < 1 or not math.isfinite(args.delay) or args.delay < 0:
        parser.error("Кількість має бути додатною, а затримка скінченною та невід’ємною.")
    try:
        with local_service(args.delay) as url:
            synchronous_request(url)
            results = benchmark(url, args.requests, args.workers)
    except (OSError, aiohttp.ClientError, ValueError, RuntimeError) as error:
        parser.exit(1, f"Помилка benchmark: {error}\n")
    print(f"{'Режим':<22} {'Запити':>8} {'Час, с':>10}")
    for mode, completed, seconds in results:
        print(f"{mode:<22} {completed:>8} {seconds:>10.3f}")
    print(f"Найшвидший у цьому запуску · {min(results, key=lambda row: row[2])[0]}")


if __name__ == "__main__":
    main()
