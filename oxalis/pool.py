import asyncio
import contextlib
import logging
import typing as tp
from asyncio.queues import Queue

logger = logging.getLogger("oxalis_pool")


class Pool:
    def __init__(
        self,
        name: str = "",
        limit: int = 0,
        concurrency: int = 100,
        timeout: tp.Union[int, float, None] = 5 * 60,
    ):
        self.name = name
        self.concurrency = limit or concurrency
        if not self.concurrency:
            raise ValueError("concurrency can't be 0, use -1 for no limit")
        self.timeout = timeout
        self.pending_queue: Queue[tp.Tuple[tp.Awaitable, float | None]] = Queue()
        self._done_event = asyncio.Event()
        self.futures: tp.Set[asyncio.Future] = set()
        self.running_count = 0
        self.running = True

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}-{self.name} <running_count: {self.running_count}, pending_count: {self.pending_queue.qsize()}>"

    def spawn(
        self, coroutine: tp.Awaitable, pending: bool = True, timeout: float | None = -1
    ) -> tp.Optional[asyncio.Future]:
        if not self.running:
            raise RuntimeError("This pool has been closed")

        if self.has_slot:
            return self._ensure_future(coroutine, timeout=timeout)
        elif pending:
            self.pending_queue.put_nowait((coroutine, timeout))
            return None
        else:
            return None

    def ensure_future(
        self, coroutine: tp.Awaitable, pending: bool = True, timeout: float | None = -1
    ) -> tp.Optional[asyncio.Future]:
        return self.spawn(coroutine, pending=pending, timeout=timeout)

    def _ensure_future(self, coroutine: tp.Awaitable, timeout: float | None):
        timeout = self.timeout if timeout == -1 else timeout
        self.running_count += 1
        f = asyncio.ensure_future(asyncio.wait_for(coroutine, timeout=timeout))
        f.add_done_callback(self.on_future_done)
        self.futures.add(f)
        return f

    async def wait_spawn(
        self, coroutine: tp.Awaitable, timeout: float = -1
    ) -> tp.Optional[asyncio.Future]:
        while self.running:
            f = self.spawn(coroutine, pending=False, timeout=timeout)
            if f:
                return f
            else:
                await self._wait_any_done()
        return None

    @property
    def has_slot(self) -> bool:
        return self.concurrency < 0 or self.running_count < self.concurrency

    @contextlib.asynccontextmanager
    async def slot(self) -> tp.AsyncIterator[None]:
        """
        Run the caller's own code within the concurrency limit. A closed pool still
        gives slots, so work that was accepted before closing can finish.
        """
        while not self.has_slot:
            await self._wait_any_done()
        self.running_count += 1
        try:
            yield
        finally:
            self._release_slot()

    @property
    def done(self) -> bool:
        return not (self.running_count or self.pending_queue.qsize())

    async def _wait_any_done(self):
        # set() wakes every current waiter, so clearing here can't lose a wakeup
        self._done_event.clear()
        await self._done_event.wait()

    async def wait_done(self):
        while not self.done:
            await self._wait_any_done()

    def close(self, force=False):
        logger.info(f"Close {'(force)' if force else ''} {self}...")
        self.running = False
        if force:
            self.running = False
            while not self.pending_queue.empty():
                self.pending_queue.get_nowait()
            for f in self.futures:
                f.cancel()

    async def wait_close(self):
        self.close()
        await self.wait_done()

    def force_close(self):
        self.close(force=True)

    def check_future(self, f: asyncio.Future):
        if f.cancelled():
            logger.warning(f"Task cancelled in {self}")
            return
        e = f.exception()
        if e:
            try:
                raise e
            except BaseException:
                logger.exception(e)

    def on_future_done(self, f: asyncio.Future):
        self.futures.remove(f)
        self.check_future(f)
        self._release_slot()

    def _release_slot(self):
        self.running_count -= 1
        self._done_event.set()
        if self.has_slot and not self.pending_queue.empty():
            self._ensure_future(*self.pending_queue.get_nowait())
