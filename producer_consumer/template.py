# template.py
import asyncio
from typing import Literal, Any, Callable, Awaitable

TaskType = dict[Literal["type", "payload"], Any]


async def producer(*, queue: asyncio.Queue[TaskType]
                   , data_source: list[Any]
                   , num_workers: int) -> None:
    """producer
    Puts tasks to the queue.
    Inserts "poison pill" to the queue when done.

    Args:
        queue (asyncio.Queue[TaskType]): queue with expected key-value pairs (keys - "type", "payload")
        data_source (list[Any]): data to be processed in the task
        num_workers (int): amount of workers
    """

    for item in data_source:
        task: TaskType = {"type": "task", "payload": item}
        await queue.put(task)

    for _ in range(num_workers):
        await queue.put({"type": "shutdown", "payload": None})


# consumer
async def worker(*, worker_id: int
                 , queue: asyncio.Queue[TaskType]
                 , handler: Callable[..., Awaitable[None]]) -> None:
    
    """worker
    Processes the task from the queue.

    Args:
        worker_id (int): internal worker identifier for debug/logging
        queue (asyncio.Queue[TaskType]): queue with expected key-value pairs (keys - "type", "payload")
        handler (Callable[..., Awaitable[None]]): function to be implemented in the task
    """

    while True:
        task: TaskType = await queue.get()

        # Poison pill detection
        if task["type"] == "shutdown":
            print(f"Worker {worker_id} - Shutdown received.")
            break

        try:
            print(f"Worker {worker_id} - Processing {task['payload']}")
            await handler(worker_id=worker_id, data=task["payload"])

        except Exception as e:
            print(f"Worker {worker_id} - Error: {e}")

        finally:
            queue.task_done()

    print(f"Worker {worker_id} - Exited.")
    