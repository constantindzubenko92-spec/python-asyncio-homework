"""Produce five items and distribute them among multiple async consumers."""

import asyncio


async def producer(queue: asyncio.Queue, *, delay: float = 1) -> None:
    for item in range(1, 6):
        await asyncio.sleep(delay)
        await queue.put(item)
        print(f"Додано завдання {item}")


async def consumer(queue: asyncio.Queue, *, label: str = "Споживач",
                   delay: float = 2) -> list[int]:
    processed = []
    while True:
        item = await queue.get()
        try:
            if item is None:
                return processed
            await asyncio.sleep(delay)
            print(f"{label} завершив завдання {item}")
            processed.append(item)
        finally:
            queue.task_done()


async def main(consumers: int = 2, *, producer_delay: float = 1,
               consumer_delay: float = 2) -> list[int]:
    if consumers < 1:
        raise ValueError("Потрібен хоча б один споживач.")
    queue: asyncio.Queue[int | None] = asyncio.Queue()

    async def produce_and_close():
        await producer(queue, delay=producer_delay)
        for _ in range(consumers):
            await queue.put(None)

    _, *results = await asyncio.gather(
        produce_and_close(),
        *(consumer(queue, label=f"Споживач {index + 1}", delay=consumer_delay)
          for index in range(consumers)),
    )
    await queue.join()
    return [task for completed in results for task in completed]


if __name__ == "__main__":
    asyncio.run(main())
