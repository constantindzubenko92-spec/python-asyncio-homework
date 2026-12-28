"""Tests for async task lifetimes, HTTP, files and benchmark accounting."""

import asyncio
import base64
import io
import tempfile
import unittest
from contextlib import asynccontextmanager, redirect_stdout
from pathlib import Path
from unittest.mock import patch

import aiohttp
from aiohttp import web

import task_01_async_basics as basics
import task_02_http as http
import task_03_queue as queue_demo
import task_04_timeout as timeout
import task_05_server as server
import task_06_images as images
import task_07_benchmark as benchmarks

PNG = base64.b64decode(
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8"
    "/x8AAwMCAO+jz1sAAAAASUVORK5CYII="
)


@asynccontextmanager
async def running(app):
    runner = web.AppRunner(app)
    await runner.setup()
    try:
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        yield f"http://127.0.0.1:{runner.addresses[0][1]}"
    finally:
        await runner.cleanup()


class AsyncTests(unittest.IsolatedAsyncioTestCase):
    async def test_simulated_downloads_overlap(self):
        started = [0]
        all_started = asyncio.Event()
        real_timeout = asyncio.wait_for

        async def pretend_to_wait(seconds):
            self.assertEqual(seconds, 3.0)
            started[0] += 1
            if started[0] == 3:
                all_started.set()
            await real_timeout(all_started.wait(), timeout=2)

        with patch.object(basics.random, "uniform", return_value=3.0) as duration:
            with patch.object(basics.asyncio, "sleep", side_effect=pretend_to_wait):
                with redirect_stdout(io.StringIO()) as output:
                    self.assertEqual(await basics.main(["a", "b", "c"]), [3.0] * 3)
        self.assertEqual(duration.call_count, 3)
        self.assertIn("b → 3.00", output.getvalue())

    async def test_fetch_all_handles_success_and_errors_independently(self):
        gate = asyncio.Event()
        reached = set()

        async def page(request):
            key = request.match_info["key"]
            reached.add(key)
            if len(reached) == 2:
                gate.set()
            await asyncio.wait_for(gate.wait(), timeout=2)
            return web.Response(text=key)

        app = web.Application()
        app.router.add_get("/page/{key}", page)
        async with running(app) as url:
            urls = [url + "/page/first", url + "/missing", url + "/page/second"]
            results = await http.fetch_all(urls)
        self.assertEqual([results[0], results[2]], ["first", "second"])
        self.assertIn("404", results[1])
        self.assertTrue((await http.fetch_content("wrong address")).startswith(http.ERROR_PREFIX))

    async def test_queue_processes_exactly_five_items(self):
        with redirect_stdout(io.StringIO()):
            history = await asyncio.wait_for(queue_demo.main(
                3, producer_delay=0, consumer_delay=0
            ), timeout=2)
        self.assertEqual(sorted(history), [1, 2, 3, 4, 5])

    async def test_timeout_cancels_the_slow_task(self):
        cleaned = asyncio.Event()

        async def stub(_delay):
            try:
                await asyncio.Event().wait()
            finally:
                cleaned.set()

        with patch.object(timeout, "slow_task", side_effect=stub) as slow:
            with redirect_stdout(io.StringIO()) as output:
                self.assertFalse(await timeout.main(0.02))
        slow.assert_awaited_once()
        self.assertTrue(cleaned.is_set())
        self.assertIn("Перевищено", output.getvalue())
        with redirect_stdout(io.StringIO()):
            self.assertTrue(await timeout.main(1, delay=0))

    async def test_slow_route_does_not_block_root(self):
        slow_started = asyncio.Event()

        @web.middleware
        async def mark_slow(request, handler):
            if request.path == "/slow":
                slow_started.set()
            return await handler(request)

        app = server.create_app(slow_delay=0.25)
        app.middlewares.append(mark_slow)
        async with running(app) as url, aiohttp.ClientSession() as session:
            async def get(path):
                async with session.get(url + path) as response:
                    return response.status, await response.text()

            slow_request = asyncio.create_task(get("/slow"))
            try:
                await asyncio.wait_for(slow_started.wait(), timeout=2)
                self.assertEqual(await get("/"), (200, "Hello, World!"))
                self.assertFalse(slow_request.done())
                self.assertEqual(await slow_request, (200, "Operation completed"))
            finally:
                await asyncio.gather(slow_request, return_exceptions=True)

    async def test_image_batch_saves_bytes_and_handles_partial_failure(self):
        gate = asyncio.Event()
        requested = set()

        async def image(request):
            requested.add(request.path)
            if len(requested) == 2:
                gate.set()
            await asyncio.wait_for(gate.wait(), timeout=2)
            return web.Response(body=PNG, content_type="image/png")

        async def text(_):
            return web.Response(text="plain text")

        app = web.Application()
        app.router.add_get("/image/{key}", image)
        app.router.add_get("/text", text)
        with tempfile.TemporaryDirectory() as folder:
            out = Path(folder)
            async with running(app) as url:
                results = await images.main([
                    (url + "/image/one", out / "one.png"),
                    (url + "/text", out / "bad.png"),
                    (url + "/image/two", out / "two.png"),
                ])
                with self.assertRaises(FileExistsError):
                    await images.download_image(url + "/image/one", out / "one.png")
            self.assertEqual([results[0].read_bytes(), results[2].read_bytes()], [PNG, PNG])
            self.assertIsInstance(results[1], ValueError)
            self.assertEqual(set(out.iterdir()), {out / "one.png", out / "two.png"})


class BenchmarkTests(unittest.TestCase):
    def test_all_five_modes_complete_same_number_of_real_requests(self):
        with benchmarks.local_service(0.001) as url:
            results = benchmarks.benchmark(url, count=10, workers=3)
        self.assertEqual(len(results), 5)
        self.assertEqual([success for _, success, _ in results], [10] * 5)
        self.assertTrue(all(seconds > 0 for _, _, seconds in results))


if __name__ == "__main__":
    unittest.main()
