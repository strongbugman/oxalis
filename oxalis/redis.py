from __future__ import annotations

import asyncio
import time
import typing as tp
import uuid

from redis.asyncio.client import Redis

from .base import PARAM, RT
from .base import Oxalis as _Oxalis
from .base import Task as _Task
from .base import TaskCodec, logger
from .pool import Pool

TASK_TV = tp.TypeVar("TASK_TV", bound="Task")

# Move a due message from the delay queue to its target in one step, so it's neither
# lost on a connection error nor scheduled twice by concurrent workers.
# KEYS: delay queue, target; ARGV: delayed member, RPUSH|PUBLISH, message
MOVE_DELAYED_SCRIPT = """
if not redis.call('ZSCORE', KEYS[1], ARGV[1]) then
    return 0
end
-- A failed command isn't rolled back, so remove the message only after it's sent
redis.call(ARGV[2], KEYS[2], ARGV[3])
return redis.call('ZREM', KEYS[1], ARGV[1])
"""


class Queue:
    NAME_PREFIX = "oxalis_queue_"

    def __init__(self, name: str, consumer_count: int = 3) -> None:
        self.name = self.NAME_PREFIX + name
        self.consumer_count = consumer_count

    def __hash__(self) -> int:
        return hash(self.name)


class PubsubQueue(Queue):
    def __init__(self, name: str, consumer_count: int = 1) -> None:
        super().__init__(name, consumer_count=consumer_count)
        if self.consumer_count != 1:
            raise ValueError("Wrong consumer count for pubsub queue")


class Task(_Task[PARAM, RT]):
    def __init__(
        self,
        oxalis: Oxalis,
        func: tp.Callable,
        queue: Queue,
        name="",
        timeout: float = -1,
    ) -> None:
        super().__init__(oxalis, func, name, timeout)
        self.queue = queue
        self.delay_timeout: int | None = None

    def config(
        self: TASK_TV,
        delay_timeout: int | None = None,
        **__,
    ) -> TASK_TV:
        task = super().config()
        task.delay_timeout = delay_timeout
        return task


class Oxalis(_Oxalis[Task]):
    def __init__(
        self,
        client: Redis,
        task_cls: tp.Type[Task] = Task,
        task_codec: TaskCodec = TaskCodec(),
        pool: tp.Optional[Pool] = None,
        timeout: float = 2.0,
        worker_num: int = 0,
        test: bool = False,
        default_queue_name: str = "default",
        delay_queue_name: str = "delay_default",
    ) -> None:
        super().__init__(
            task_cls=task_cls,
            task_codec=task_codec,
            pool=pool or Pool(name="default", concurrency=-1),
            timeout=timeout,
            worker_num=worker_num,
            test=test,
        )
        self.client = client
        self.default_queue = Queue(default_queue_name)
        self.delay_queue = Queue(delay_queue_name)
        self._unknown_delayed_tasks: tp.Set[str] = set()

    async def connect(self):
        await self.client.initialize()

    async def disconnect(self):
        await self.client.close()

    async def send_task(self, task: Task, *task_args, **task_kwargs):
        if task.name not in self.tasks:
            raise ValueError(f"Task {task} not register")
        content = self.task_codec.encode(task, task_args, task_kwargs)
        if task.delay_timeout:
            logger.debug(
                f"Send task {task} to worker with {task.delay_timeout}s delay..."
            )
            await self.client.zadd(
                self.delay_queue.name,
                {uuid.uuid1().bytes + content: time.time() + task.delay_timeout},
            )
        else:
            logger.debug(f"Send task {task} to worker...")
            if isinstance(task.queue, PubsubQueue):
                await self.client.publish(task.queue.name, content)
            else:
                await self.client.rpush(task.queue.name, content)

    def register(
        self,
        *,
        task_name: str = "",
        timeout: float = -1,
        queue: tp.Optional[Queue] = None,
        pool: tp.Optional[Pool] = None,
        **_,
    ) -> tp.Callable[
        [tp.Callable[PARAM, tp.Union[tp.Awaitable[RT], RT]]], Task[PARAM, RT]
    ]:
        def wrapped(func):
            task = self.task_cls(
                self,
                func,
                queue or self.default_queue,
                name=task_name,
                timeout=timeout,
            )
            task.pool = pool
            self.register_task(task)
            return task

        return wrapped

    async def _schedule_delayed_message(
        self, fetch_count: int = 100, time_offset: float = 0.05
    ):
        while self.running:
            try:
                await self._schedule_due_messages(fetch_count, time_offset)
            except Exception as e:
                logger.exception(e)
                await asyncio.sleep(self.timeout)
            else:
                await asyncio.sleep(time_offset)

    async def _schedule_due_messages(self, fetch_count: int, time_offset: float):
        max_score = time.time() + time_offset
        skipped = 0
        while self.running:
            members = tp.cast(
                tp.List[bytes],
                await self.client.zrangebyscore(
                    self.delay_queue.name,
                    min=0,
                    max=max_score,
                    start=skipped,
                    num=fetch_count,
                ),
            )
            for member in members:
                content = member[16:]  # strip the uuid added by send_task()
                try:
                    task, _, _ = self.load_task(content)
                except Exception as e:
                    # May belong to another app sharing this delay queue, so keep it
                    skipped += 1
                    if str(e) not in self._unknown_delayed_tasks:
                        self._unknown_delayed_tasks.add(str(e))
                        logger.warning(f"Skip delayed message: {e}")
                    continue
                command = "PUBLISH" if isinstance(task.queue, PubsubQueue) else "RPUSH"
                await tp.cast(
                    tp.Awaitable,
                    self.client.eval(
                        MOVE_DELAYED_SCRIPT,
                        2,
                        self.delay_queue.name,
                        task.queue.name,
                        member,  # type: ignore
                        command,
                        content,  # type: ignore
                    ),
                )
            if len(members) < fetch_count:
                return

    async def _receive_message(self, queue: Queue):
        # Timeout is applied per task in load_and_execute_task()
        pool = Pool(name=queue.name, concurrency=queue.consumer_count, timeout=None)
        self.pools.append(pool)
        self.consuming_count += 1
        try:
            while self.running:
                content = await self.client.blpop(queue.name, timeout=self.timeout)
                if not content:
                    continue
                else:
                    await pool.wait_spawn(
                        self.on_message_receive(tp.cast(bytes, content[1]))
                    )
        except Exception as e:
            self.health = False
            raise e from None
        finally:
            self.consuming_count -= 1

    async def _receive_pubsub_message(self, queue: Queue):
        # Timeout is applied per task in load_and_execute_task()
        pool = Pool(name=queue.name, concurrency=queue.consumer_count, timeout=None)
        self.pools.append(pool)
        self.consuming_count += 1
        # A pubsub connection can't be read by several consumers
        pubsub = self.client.pubsub()
        try:
            while self.running:
                if not pubsub.subscribed:
                    await pubsub.subscribe(queue.name)
                content = await pubsub.get_message(
                    ignore_subscribe_messages=True, timeout=self.timeout
                )
                if not content:
                    continue
                else:
                    await pool.wait_spawn(self.on_message_receive(content["data"]))
        except Exception as e:
            self.health = False
            raise e from None
        finally:
            try:
                await pubsub.close()
            finally:
                self.consuming_count -= 1

    def _run_worker(self):
        """
        Limit queue consume concurrency by pool
        """
        queue_names = set()
        pubsub_queue_names = set()
        for t in self.tasks.values():
            if isinstance(t.queue, PubsubQueue):
                pubsub_queue_names.add(t.queue)
            else:
                queue_names.add(t.queue)
        for queue in queue_names:
            asyncio.ensure_future(self._receive_message(queue))
        for queue in pubsub_queue_names:
            asyncio.ensure_future(self._receive_pubsub_message(queue))
        asyncio.ensure_future(self._schedule_delayed_message())
