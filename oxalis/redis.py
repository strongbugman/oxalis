from __future__ import annotations

import asyncio
import time
import typing as tp
import uuid
from contextlib import suppress

from redis.asyncio.client import Redis
from redis.exceptions import ResponseError

from .base import PARAM, RT, TaskCodec, logger
from .base import Oxalis as _Oxalis
from .base import Task as _Task
from .pool import Pool

TASK_TV = tp.TypeVar("TASK_TV", bound="Task")

# Move a due message from the delay queue to its target in one step, so it's neither
# lost on a connection error nor scheduled twice by concurrent workers.
# KEYS: delay queue, target; ARGV: delayed member, RPUSH|PUBLISH, message
# Return 0 if the message has to stay in the delay queue
MOVE_DELAYED_SCRIPT = """
if not redis.call('ZSCORE', KEYS[1], ARGV[1]) then
    return 1
end
-- A failed command isn't rolled back, so remove the message only after it's sent
if redis.call(ARGV[2], KEYS[2], ARGV[3]) == 0 then
    return 0  -- published without any subscriber
end
redis.call('ZREM', KEYS[1], ARGV[1])
return 1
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
        self._delayed_warnings: tp.Set[str] = set()
        # Messages which stay in the delay queue are only checked by full sweeps
        self._sweep_from: float = 0
        self._next_full_sweep: float = 0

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
        started = time.monotonic()
        full = not self._sweep_from or started >= self._next_full_sweep
        max_score = time.time() + time_offset
        # Page by score. An offset is only needed for kept messages of the same score
        cursor = 0 if full else self._sweep_from
        offset = 0
        kept = False
        while self.running:
            page = tp.cast(
                tp.List[tp.Tuple[bytes, float]],
                await self.client.zrangebyscore(
                    self.delay_queue.name,
                    min=cursor,
                    max=max_score,
                    start=offset,
                    num=fetch_count,
                    withscores=True,
                ),
            )
            for member, score in page:
                if await self._move_delayed_message(member):
                    continue
                kept = True
                if score == cursor:
                    offset += 1
                else:
                    cursor, offset = score, 1
            if len(page) < fetch_count:
                break

        if full:
            now = time.monotonic()
            # A big backlog must not keep the worker busy
            self._next_full_sweep = now + max(self.timeout, 10 * (now - started))
        if kept or not full:
            # Overlap a bit, senders' clocks are not exactly the same
            self._sweep_from = max_score - 1
        else:
            self._sweep_from = 0

    async def _move_delayed_message(self, member: bytes) -> bool:
        """Return False if the message stays in the delay queue"""
        content = member[16:]  # strip the uuid added by send_task()
        try:
            task, _, _ = self.load_task(content)
        except Exception as e:
            # May belong to another app sharing this delay queue
            self._warn_delayed(f"Skip delayed message: {e}")
            return False
        command = "PUBLISH" if isinstance(task.queue, PubsubQueue) else "RPUSH"
        try:
            moved = await tp.cast(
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
        except ResponseError as e:
            # Such as a target of wrong type, other targets may still work
            self._warn_delayed(f"Move delayed message of {task} failed: {e}")
            return False
        return bool(moved)

    def _warn_delayed(self, message: str):
        if message not in self._delayed_warnings:
            self._delayed_warnings.add(message)
            logger.warning(message)

    def _get_blpop_timeout(self) -> float:
        """
        Stay well below the client's socket timeout. If the client gives up first, a
        message popped at that moment is lost.
        """
        pool = self.client.connection_pool
        connection = pool.connection_class(**pool.connection_kwargs)
        socket_timeout = getattr(connection, "socket_timeout", None)
        return min(self.timeout, socket_timeout / 2) if socket_timeout else self.timeout

    async def _on_consumer_error(self, name: str, e: Exception):
        self._set_consumer_health(name, False)
        logger.warning(f"Consume {name} failed, retry later: {e!r}")
        await asyncio.sleep(self.timeout)

    async def _receive_message(self, queue: Queue):
        # Timeout is applied per task in load_and_execute_task()
        pool = Pool(name=queue.name, concurrency=queue.consumer_count, timeout=None)
        self.pools.append(pool)
        self.consuming_count += 1
        try:
            timeout = self._get_blpop_timeout()
            while self.running:
                try:
                    content = await self.client.blpop(queue.name, timeout=timeout)
                except Exception as e:
                    await self._on_consumer_error(queue.name, e)
                    continue
                self._set_consumer_health(queue.name, True)
                if content:
                    await pool.wait_spawn(
                        self.on_message_receive(tp.cast(bytes, content[1]))
                    )
        except Exception:
            self._set_consumer_health(queue.name, False)
            raise
        finally:
            self.consuming_count -= 1

    async def _receive_pubsub_message(self, queue: Queue):
        # Timeout is applied per task in load_and_execute_task()
        pool = Pool(name=queue.name, concurrency=queue.consumer_count, timeout=None)
        self.pools.append(pool)
        self.consuming_count += 1
        name = f"{queue.name}(pubsub)"  # there may be a list with the same name
        # A pubsub connection can't be read by several consumers
        pubsub = self.client.pubsub()
        try:
            while self.running:
                try:
                    if not pubsub.subscribed:
                        await pubsub.subscribe(queue.name)
                    content = await pubsub.get_message(
                        ignore_subscribe_messages=True, timeout=self.timeout
                    )
                except Exception as e:
                    with suppress(Exception):
                        await pubsub.close()
                    pubsub = self.client.pubsub()
                    await self._on_consumer_error(name, e)
                    continue
                self._set_consumer_health(name, True)
                if content:
                    await pool.wait_spawn(self.on_message_receive(content["data"]))
        finally:
            try:
                await pubsub.close()
            finally:
                self.consuming_count -= 1

    def _run_worker(self) -> None:
        """
        Limit queue consume concurrency by pool
        """
        # Several queue objects with one name are one queue
        queues: tp.Dict[str, Queue] = {}
        pubsub_queues: tp.Dict[str, Queue] = {}
        for t in self.tasks.values():
            same_kind = pubsub_queues if isinstance(t.queue, PubsubQueue) else queues
            queue = same_kind.setdefault(t.queue.name, t.queue)
            if queue.consumer_count != t.queue.consumer_count:
                logger.warning(
                    f"{queue.name} has different consumer counts, the lowest is used"
                )
                same_kind[queue.name] = min(
                    queue, t.queue, key=lambda q: q.consumer_count
                )
        for queue in queues.values():
            self._run_background(self._receive_message(queue))
        for queue in pubsub_queues.values():
            self._run_background(self._receive_pubsub_message(queue))
        self._run_background(self._schedule_delayed_message())
