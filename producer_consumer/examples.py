# examples.py
import asyncio
import random
from template import producer, worker


async def fake_process(*, worker_id: int, data: int) -> None:
    delay = random.uniform(0, 5)
    await asyncio.sleep(delay)
    print(f"Worker {worker_id} - Processed {data} ({delay:.2f}s)")


async def main() -> None:
    # Initialization of queue, data source, and number of workers
    queue = asyncio.Queue()
    data = list(range(10))
    num_workers = 5

    # Creating workers
    workers = [
        asyncio.create_task(worker(worker_id=i, queue=queue, handler=fake_process))
        for i in range(num_workers)
    ]

    # Waiting until the queue will be ready.
    await producer(queue=queue, data_source=data, num_workers=num_workers)

    # Waiting until the queue will be entirely processed.
    await queue.join()

    # Waiting workers to be 'shutdown'.
    await asyncio.gather(*workers)

if __name__ == '__main__':
    asyncio.run(main())