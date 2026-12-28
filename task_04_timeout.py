"""Cancel a slow coroutine if it exceeds the allowed time."""

import asyncio


async def slow_task(delay: float = 10) -> str:
    await asyncio.sleep(delay)
    return "Завдання завершено."


async def main(timeout: float = 5, *, delay: float = 10) -> bool:
    try:
        result = await asyncio.wait_for(slow_task(delay), timeout=timeout)
    except TimeoutError:
        print(f"Перевищено час очікування ({timeout:g} с).")
        return False
    print(result)
    return True


if __name__ == "__main__":
    asyncio.run(main())
