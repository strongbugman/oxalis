from __future__ import annotations

import abc
import asyncio
import copy
import inspect
import json
import logging
import multiprocessing
import os
import signal
import time
import typing as tp
from contextlib import suppress

from .pool import Pool

logger = logging.getLogger("oxalis")


TASK_TV = tp.TypeVar("TASK_TV", bound="Task")
PARAM = tp.ParamSpec("PARAM")
RT = tp.TypeVar("RT")

CLOSE_SIGNALS = (signal.SIGINT, signal.SIGTERM)


class TaskNotFoundError(ValueError):
    pass


def ensure_event_loop() -> asyncio.AbstractEventLoop:
    """Python 3.14 no longer creates the main thread's event loop implicitly"""
    try:
        return asyncio.get_event_loop()
    except RuntimeError:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        return loop


class Task(tp.Generic[PARAM, RT]):
    # Limits this task instead of the app's default pool
    pool: tp.Optional[Pool] = None

    def __init__(
        self,
        oxalis: Oxalis,
        func: tp.Callable[PARAM, RT],
        name="",
        timeout: float = -1,
    ) -> None:
        self.oxalis = oxalis
        self.func = func
        self.name = name or self.get_name()
        self.timeout = timeout

    def config(self: TASK_TV, **__) -> TASK_TV:
        """
        Return a configured copy. The registered task is shared by all callers,
        so changing it in place would leak one call's config into another.
        """
        return copy.copy(self)

    def clean_config(self):
        pass

    def __repr__(self) -> str:
        return f"<{self.__class__.__name__}({self.name})>"

    async def __call__(self, *args: PARAM.args, **kwargs: PARAM.kwargs) -> RT:
        ret = self.func(*args, **kwargs)
        if inspect.iscoroutine(ret):
            ret = await ret

        return ret

    async def delay(self, *args: PARAM.args, **kwargs: PARAM.kwargs) -> None:
        if self.oxalis.test:
            await self.__call__(*args, **kwargs)
        else:
            try:
                await self.oxalis.send_task(self, *args, **kwargs)
            finally:
                self.clean_config()

    def get_name(self) -> str:
        return ".".join((self.func.__module__, self.func.__name__))


class TaskCodec:
    MESSAGE_TYPE = tp.Tuple[str, tp.Sequence[tp.Any], tp.Dict[str, tp.Any]]

    @classmethod
    def encode(
        cls,
        task: Task,
        task_args: tp.Sequence[tp.Any],
        task_kwargs: tp.Dict[str, tp.Any],
    ) -> bytes:
        return json.dumps([task.name, list(task_args), task_kwargs]).encode()

    @classmethod
    def decode(cls, content: bytes) -> MESSAGE_TYPE:
        return json.loads(content)


class Oxalis(abc.ABC, tp.Generic[TASK_TV]):
    READY_FILE_PATH: tp.ClassVar[str] = "/tmp/oxalis_ready"  # noqa: S108
    HEARTBEAT_FILE_PATH: tp.ClassVar[str] = "/tmp/oxalis_heartbeat"  # noqa: S108

    def __init__(
        self,
        task_cls: tp.Type[TASK_TV],
        task_codec: TaskCodec = TaskCodec(),
        pool: tp.Optional[Pool] = None,
        timeout: float = 5.0,
        worker_num: int = 0,
        test: bool = False,
    ) -> None:
        self.task_cls = task_cls
        self.tasks: tp.Dict[str, TASK_TV] = {}
        self.task_codec = task_codec
        self.pools: tp.List[Pool] = [pool or Pool()]
        self.running = False
        self.timeout = timeout
        self.test = test
        self._on_close_signal_count = 0
        # Close requests forwarded by the master, shared with its workers
        self._forwarded_close_count: tp.Any = None
        self._seen_forwarded_close_count = 0
        self._master_pid: tp.Optional[int] = None
        self._loop: tp.Optional[asyncio.AbstractEventLoop] = None
        self._workers: tp.List[tp.Any] = []
        self.worker_num = worker_num or os.cpu_count()
        self.is_worker = False
        self.consuming_count = 0
        self.health = True
        self._broken_consumers: tp.Set[str] = set()
        self._background_tasks: tp.Set[asyncio.Future] = set()

    def __repr__(self) -> str:
        return f"<{self.__class__.__name__}(pid-{os.getpid()})>"

    @property
    def pool(self) -> Pool:
        return self.pools[0]

    async def connect(self):
        pass

    async def wait_close(self):
        while self.consuming_count:
            await asyncio.sleep(self.timeout)

    async def disconnect(self):
        pass

    @abc.abstractmethod
    async def send_task(
        self,
        task: TASK_TV,
        *task_args,
        **task_kwargs,
    ):
        pass

    async def exec_task(self, task: TASK_TV, *task_args, **task_kwargs):
        logger.debug(f"Worker {self} execute task {task}...")
        await task(*task_args, **task_kwargs)

    def run_worker_master(self):
        for task in self.tasks.values():
            logger.info(f"Registered Task: {task}")

        # Tasks and connections can't be pickled, so workers must be forked
        ctx = multiprocessing.get_context("fork")
        self._master_pid = os.getpid()
        self._forwarded_close_count = ctx.RawValue("i", 0)
        self._workers = [
            ctx.Process(target=self.run_worker) for _ in range(self.worker_num)
        ]
        # Hold close signals until all workers exist; workers inherit the mask and
        # release it in run_worker()
        signal.pthread_sigmask(signal.SIG_BLOCK, CLOSE_SIGNALS)
        try:
            for sig in CLOSE_SIGNALS:
                signal.signal(sig, self.close)
            for p in self._workers:
                p.start()
        finally:
            signal.pthread_sigmask(signal.SIG_UNBLOCK, CLOSE_SIGNALS)
        for p in self._workers:
            p.join()

    def run_worker(self):
        logger.info(f"Run worker: {self}...")
        self.running = True
        self.is_worker = True
        self._loop = loop = ensure_event_loop()
        signal.pthread_sigmask(signal.SIG_UNBLOCK, CLOSE_SIGNALS)
        self.on_worker_init()
        loop.run_until_complete(self.connect())
        self._run_worker()
        loop.run_until_complete(self.work())
        self.on_worker_close()

    @abc.abstractmethod
    def _run_worker(self):
        pass

    async def work(self):
        with open(self.READY_FILE_PATH, "w") as f:
            f.write(f"{time.time():.0f}\n")
        while self.running:
            if self.health:
                with open(self.HEARTBEAT_FILE_PATH, "w") as f:
                    f.write(f"{time.time():.0f}\n")
            await asyncio.sleep(self.timeout)

        await self.wait_close()
        await asyncio.wait(
            [asyncio.get_event_loop().create_task(p.wait_close()) for p in self.pools],
        )
        await self.disconnect()
        with suppress(FileNotFoundError):
            os.remove(self.READY_FILE_PATH)
        with suppress(FileNotFoundError):
            os.remove(self.HEARTBEAT_FILE_PATH)

    def close_worker(self, force: bool = False):
        logger.info(f"Close worker{'(force)' if force else ''}: {self}...")
        self.running = False
        if force:
            logger.warning(f"Force close: {self}, may lose some message!")
            for p in self.pools:
                p.force_close()

    def _run_background(self, coroutine: tp.Coroutine) -> None:
        # The event loop only keeps weak references
        task = asyncio.ensure_future(coroutine)
        self._background_tasks.add(task)
        task.add_done_callback(self._on_background_done)

    def _on_background_done(self, task: asyncio.Future) -> None:
        self._background_tasks.discard(task)
        if not task.cancelled() and task.exception():
            logger.error(f"{self} background task failed", exc_info=task.exception())

    def _set_consumer_health(self, name: str, health: bool):
        if health:
            self._broken_consumers.discard(name)
        else:
            self._broken_consumers.add(name)
        self.health = not self._broken_consumers

    def register_task(self, task: TASK_TV):
        if task.name in self.tasks:
            raise ValueError("double task, check task name")
        self.tasks[task.name] = task

    def register(
        self,
        *,
        task_name: str = "",
        timeout: float = -1,
        **_,
    ) -> tp.Callable[
        [tp.Callable[PARAM, tp.Union[tp.Awaitable[RT], RT]]], Task[PARAM, RT]
    ]:
        def wrapped(func: tp.Callable[PARAM, RT]):
            task = self.task_cls(self, func, name=task_name, timeout=timeout)
            self.register_task(task)
            return task

        return wrapped

    def load_task(self, content: bytes) -> tp.Tuple[TASK_TV, tp.Sequence, tp.Dict]:
        task_name, task_args, task_kwargs = self.task_codec.decode(content)
        if task_name not in self.tasks:
            raise TaskNotFoundError(f"task_name {task_name} not found!")

        return self.tasks[task_name], task_args, task_kwargs

    async def load_and_execute_task(self, content: bytes, *_):
        task, task_args, task_kwargs = self.load_task(content)
        pool = task.pool or self.pool
        async with pool.slot():  # waiting for a slot doesn't count as task time
            await asyncio.wait_for(
                self.exec_task(task, *_, *task_args, **task_kwargs),
                timeout=pool.timeout if task.timeout == -1 else task.timeout,
            )

    async def on_message_receive(self, content: bytes, *_):
        """should not raise exception"""
        try:
            return await self.load_and_execute_task(content, *_)
        except BaseException as e:
            logger.exception(e)

    def close(self, signum: int = signal.SIGTERM, *_):
        """Close self but wait pool, the master passes the signal to its workers"""
        if not self.is_worker:
            if self._master_pid == os.getpid():
                self._forwarded_close_count.value += 1
                for p in self._workers:
                    if p.is_alive():
                        os.kill(p.pid, signum)
            return
        # A signal to the process group arrives twice, directly and from the master, so
        # count both ways separately
        shared = self._forwarded_close_count
        forwarded = shared.value if shared else 0
        if forwarded > self._seen_forwarded_close_count:
            self._seen_forwarded_close_count = forwarded
        else:
            self._on_close_signal_count += 1
        force = max(self._on_close_signal_count, forwarded) >= 2
        if self._loop:
            # Called by a signal handler, which doesn't wake up a waiting loop
            self._loop.call_soon_threadsafe(self.close_worker, force)
        else:
            self.close_worker(force)

    def on_worker_init(self):
        pass

    def on_worker_close(self):
        pass
