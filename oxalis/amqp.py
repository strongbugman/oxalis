from __future__ import annotations

import asyncio
import typing as tp

import aio_pika

from .base import PARAM, RT
from .base import Oxalis as _Oxalis
from .base import Task as _Task
from .base import TaskCodec, TaskNotFoundError, logger
from .pool import Pool

TASK_TV = tp.TypeVar("TASK_TV", bound="Task")
ExchangeType = aio_pika.ExchangeType


class Exchange(aio_pika.Exchange):
    NAME_PREFIX = "oxalis_exchange_"

    def __init__(
        self,
        name: str,
        type: tp.Union[ExchangeType, str] = ExchangeType.DIRECT,
        default_routing_key: str = "",
        *,
        auto_delete: bool = False,
        durable: bool = False,
        internal: bool = False,
        passive: bool = False,
        arguments: aio_pika.abc.Arguments = None,
    ):
        self.type = self._type = type.value if isinstance(type, ExchangeType) else type
        self.name = self.NAME_PREFIX + name
        self.auto_delete = auto_delete
        self.durable = durable
        self.internal = internal
        self.passive = passive
        self.arguments = arguments or {}
        self.default_routing_key = default_routing_key

    def set_channel(self, channel: aio_pika.abc.AbstractChannel):
        self.channel = channel


class Queue(aio_pika.Queue):
    NAME_PREFIX = "oxalis_queue_"

    def __init__(
        self,
        name: str,
        durable: bool = True,
        exclusive: bool = False,
        auto_delete: bool = False,
        arguments: tp.Optional[aio_pika.abc.Arguments] = None,
        passive: bool = False,
        consumer_prefetch_count: int = 4,
        consumer_prefetch_size: int = 0,
        global_: bool = False,
    ):
        self.__get_lock = asyncio.Lock()
        self.close_callbacks = aio_pika.tools.CallbackCollection(self)
        self.name = self.NAME_PREFIX + name
        self.durable = durable
        self.exclusive = exclusive
        self.auto_delete = auto_delete
        self.arguments = arguments
        self.passive = passive
        self.consumer_prefetch_count = consumer_prefetch_count
        self.consumer_prefetch_size = consumer_prefetch_size
        self.global_ = global_

    def set_channel(self, channel: aio_pika.abc.AbstractChannel):
        self.channel = channel


class Task(_Task[PARAM, RT]):
    def __init__(
        self,
        oxalis: Oxalis,
        func: tp.Callable,
        exchange: Exchange,
        routing_key: str,
        name="",
        timeout: float = -1,
        ack_later: bool = True,
        ack_always: bool = False,
        reject: bool = True,
        reject_requeue: bool = False,
    ) -> None:
        super().__init__(oxalis, func, name, timeout)
        self.exchange = exchange
        self.routing_key = routing_key
        self.ack_later = ack_later
        self.ack_always = ack_always
        self.reject = reject
        self.reject_requeue = reject_requeue
        self.priority: int | None = None
        self.headers: tp.Dict[str, tp.Any] = {}
        if self.ack_always and self.reject:
            raise ValueError("'ack_always=True' conflict with 'reject=True'")
        if not self.ack_later and self.reject:
            raise ValueError("'reject=True' must get alone with 'ack_later=True'")
        if self.ack_always and not self.ack_later:
            raise ValueError("'ack_always=True' must get alone with 'ack_later=True'")
        if self.reject_requeue and not self.reject:
            raise ValueError("'reject_queue=True' need 'reject=True'")
        if self.ack_later and not self.reject and not self.ack_always:
            raise ValueError(
                "'reject=False' need 'ack_always=True' or 'ack_later=False', "
                "otherwise the message of a failed task is never settled"
            )

    def config(
        self: TASK_TV, priority: int | None = None, **headers: tp.Any
    ) -> TASK_TV:
        task = super().config()
        task.priority = priority
        task.headers = headers
        return task


class Oxalis(_Oxalis[Task]):
    def __init__(
        self,
        connection: tp.Union[aio_pika.abc.AbstractConnection, str],
        task_cls: tp.Type[Task] = Task,
        task_codec: TaskCodec = TaskCodec(),
        pool: tp.Optional[Pool] = None,
        timeout: float = 5.0,
        worker_num: int = 0,
        test: bool = False,
        default_exchange: tp.Optional[Exchange] = None,
        default_queue: tp.Optional[Queue] = None,
        default_routing_key="",
    ) -> None:
        super().__init__(
            task_cls=task_cls,
            task_codec=task_codec,
            pool=pool or Pool(name="default", concurrency=-1),
            timeout=timeout,
            worker_num=worker_num,
            test=test,
        )
        # An aio-pika connection needs an event loop when it is created, a url doesn't
        self._url = connection if isinstance(connection, str) else None
        self.connection: tp.Any = None if self._url else connection
        self.default_exchange = default_exchange or Exchange(
            "default", default_routing_key="default"
        )
        self.default_queue = default_queue or Queue("default")
        if default_routing_key:
            self.default_exchange.default_routing_key = default_routing_key
        self.queues: tp.List[Queue] = [self.default_queue]
        self.exchanges: tp.List[Exchange] = [self.default_exchange]
        self.bindings: tp.List[tp.Tuple[Queue, Exchange, str]] = [
            (
                self.default_queue,
                self.default_exchange,
                self.default_exchange.default_routing_key,
            )
        ]
        self.routing_keys: tp.Dict[str, str] = {}
        self.channels: tp.List[aio_pika.abc.AbstractChannel] = []
        self.consumer_tags: tp.Dict[aio_pika.queue.ConsumerTag, Queue] = {}
        self._broken_queues: tp.Set[str] = set()
        self._recoveries: tp.Dict[str, asyncio.Future] = {}
        if self.pool.concurrency >= 0:
            raise ValueError(
                "pool concurrency config must be zero, task concurrency can be configured by Queue's Qos"
            )

    @property
    def channel(self) -> aio_pika.abc.AbstractChannel:
        if not self.channels:
            raise RuntimeError("Call connect first!")
        return self.channels[0]

    async def connect(self):
        if self._url:
            self.connection = aio_pika.RobustConnection(self._url)  # type: ignore
        else:
            self.connection = self.connection.__class__(
                self.connection.url, **self.connection.kwargs
            )
        await self.connection.connect(timeout=self.timeout)
        channel = self.connection.channel()
        await channel.initialize(timeout=self.timeout)
        self.channels.append(channel)
        await self.declare(self.queues)
        await self.declare(self.exchanges)
        for q, e, k in self.bindings:
            await self.bind(q, e, k)

    async def wait_close(self):
        for recovery in self._recoveries.values():
            recovery.cancel()
        for tag, queue in list(self.consumer_tags.items()):
            try:
                # Without a connection it would wait for a reconnect
                await asyncio.wait_for(queue.cancel(tag), self.timeout)
            except Exception as e:
                logger.warning(f"Cancel consumer of {queue} failed: {e!r}")
        await super().wait_close()

    async def disconnect(self):
        for channel in self.channels:
            await channel.close()
        await self.connection.close()

    async def send_task(
        self,
        task: Task,
        *task_args,
        **task_kwargs,
    ):
        if task.name not in self.tasks:
            raise ValueError(f"Task {task} not register")
        task.exchange.set_channel(self.channel)
        # publish()'s own timeout doesn't cover waiting for a reconnect
        await asyncio.wait_for(
            task.exchange.publish(
                aio_pika.Message(
                    self.task_codec.encode(task, task_args, task_kwargs),
                    content_type="text/plain",
                    headers=task.headers,
                    priority=task.priority,
                ),
                routing_key=task.routing_key,
            ),
            self.timeout,
        )

    def register(
        self,
        *,
        task_name: str = "",
        timeout: float = -1,
        exchange: tp.Optional[Exchange] = None,
        routing_key: str = "",
        ack_later: bool = True,
        ack_always: bool = False,
        reject: bool = True,
        reject_requeue: bool = False,
        **_,
    ) -> tp.Callable[
        [tp.Callable[PARAM, tp.Union[tp.Awaitable[RT], RT]]], Task[PARAM, RT]
    ]:
        if not exchange:
            exchange = self.default_exchange
        if not routing_key:
            assert exchange
            routing_key = exchange.default_routing_key

        def wrapped(func):
            task = self.task_cls(
                self,
                func,
                exchange,
                routing_key,
                name=task_name,
                timeout=timeout,
                ack_later=ack_later,
                ack_always=ack_always,
                reject=reject,
                reject_requeue=reject_requeue,
            )
            self.register_task(task)
            self.exchanges.append(task.exchange)
            return task

        return wrapped

    def on_worker_init(self):
        super().on_worker_init()
        self.channels.clear()

    def register_queues(self, queues: tp.Sequence[Queue]):
        self.queues.extend(queues)

    def register_exchanges(self, exchanges: tp.Sequence[Exchange]):
        self.exchanges.extend(exchanges)

    def register_binding(self, queue: Queue, exchange: Exchange, routing_key: str = ""):
        self.bindings.append((queue, exchange, routing_key))

    async def declare(self, eqs: tp.Sequence[tp.Union[Queue, Exchange]]):
        _names = set()
        for eq in eqs:
            if eq.name in _names:
                continue
            eq.set_channel(self.channel)
            await eq.declare(timeout=self.timeout)
            _names.add(eq.name)

    async def bind(self, queue: Queue, exchange: Exchange, routing_key: str = ""):
        queue.set_channel(self.channel)
        exchange.set_channel(self.channel)
        await queue.bind(exchange, routing_key, timeout=self.timeout)

    async def exec_task(self, task: Task, *args, **task_kwargs):
        message: aio_pika.IncomingMessage = args[0]
        task_args = args[1:]
        if not task.ack_later:
            await message.ack()
        try:
            await super().exec_task(task, *task_args, **task_kwargs)
        except BaseException as e:
            if task.reject:
                await message.reject(requeue=task.reject_requeue)
            elif task.ack_always and task.ack_later:
                await message.ack()
            raise e from None
        if task.ack_later:
            await message.ack()

    async def load_and_execute_task(self, content: bytes, *args):
        message: aio_pika.abc.AbstractIncomingMessage = args[0]
        try:
            task, task_args, task_kwargs = self.load_task(content)
        except Exception as e:
            # Requeueing a bad message forever makes a hot loop. An unknown task gets
            # one more chance, as another worker may know it during a rolling update.
            requeue = isinstance(e, TaskNotFoundError) and not message.redelivered
            await message.reject(requeue=requeue)
            logger.warning(f"message not consumed, rejected it with {requeue=}")
            raise e from None
        try:
            if self.pool.running:
                self.pool.spawn(
                    self.exec_task(task, message, *task_args, **task_kwargs),
                    timeout=task.timeout,
                )
            else:
                raise RuntimeError("Task pool closed")
        except Exception as e:
            await message.reject(requeue=True)
            logger.warning("message not consumed, so rejected it")
            raise e from None

    async def _on_message(self, message: aio_pika.abc.AbstractIncomingMessage):
        self.consuming_count += 1
        try:
            await self.on_message_receive(message.body, message)
        finally:
            self.consuming_count -= 1

    async def _receive_message(self, queue: Queue):
        try:
            channel: tp.Any = self.connection.channel()
            self.channels.append(channel)
            await channel.initialize()
            # Only robust channels reopen. They restore their Qos, but not our consumer
            if hasattr(channel, "reopen_callbacks"):
                channel.reopen_callbacks.add(
                    lambda *_: self._on_channel_reopen(channel, queue)
                )
            await channel.set_qos(
                prefetch_count=queue.consumer_prefetch_count,
                prefetch_size=queue.consumer_prefetch_size,
                global_=queue.global_,
                timeout=self.timeout,
            )
            await self._consume(channel, queue)
        except Exception:
            self._set_queue_health(queue, False)
            raise

    async def _consume(self, channel: aio_pika.abc.AbstractChannel, queue: Queue):
        queue.set_channel(channel)
        tag = await queue.consume(self._on_message, timeout=self.timeout)
        self.consumer_tags[tag] = queue

    def _set_queue_health(self, queue: Queue, health: bool):
        if health:
            self._broken_queues.discard(queue.name)
        else:
            self._broken_queues.add(queue.name)
        self.health = not self._broken_queues

    def _on_channel_reopen(self, channel: tp.Any, queue: Queue) -> None:
        # The channel is not usable until its callbacks return, so recover in a task
        previous = self._recoveries.get(queue.name)
        if previous:
            previous.cancel()
        self._recoveries[queue.name] = asyncio.ensure_future(
            self._recover_consumer(channel, queue)
        )

    async def _recover_consumer(self, channel: tp.Any, queue: Queue):
        for tag, q in list(self.consumer_tags.items()):
            if q is queue:
                del self.consumer_tags[tag]
        while self.running:
            # A failed attempt may close the channel and so start a new recovery,
            # which has to wait too
            if queue.name in self._broken_queues:
                await asyncio.sleep(self.timeout)
            try:
                await tp.cast(tp.Any, self.channel).ready()
                await channel.ready()
                # Non durable ones are gone if the broker restarted
                await self.declare([queue])
                for q, e, k in self.bindings:
                    if q.name == queue.name:
                        await self.declare([e])
                        await self.bind(queue, e, k)
                await self._consume(channel, queue)
            except Exception as e:
                self._set_queue_health(queue, False)
                logger.warning(f"Recover consumer of {queue} failed: {e!r}")
            else:
                self._set_queue_health(queue, True)
                logger.info(f"Recovered consumer of {queue}")
                break
        # Not needed to consume this queue, so a failure must not stop it
        for exchange in list(self.exchanges):
            try:
                await self.declare([exchange])
            except Exception as e:
                logger.warning(f"Declare {exchange} again failed: {e!r}")

    def _run_worker(self):
        """
        Limit queue consume concurrency by AMQP's QOS config
        """
        queues = []
        _queues = set()
        for q in self.queues:
            if q.name in _queues:
                continue
            else:
                _queues.add(q.name)
                queues.append(q)

        for q in queues:
            asyncio.ensure_future(self._receive_message(q))
