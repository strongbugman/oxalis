import asyncio
import time
import types

import aiokafka
import pytest
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

from oxalis.kafka import Oxalis, Topic
from oxalis.pool import Pool

from .conftest import KAFKA_URL


@pytest.fixture
async def broker():
    """A fresh broker needs a while to create topics and its group coordinator"""
    admin = AIOKafkaAdminClient(bootstrap_servers=KAFKA_URL)
    await admin.start()
    try:
        missing = {"test1", "test2"} - set(await admin.list_topics())
        if missing:
            await admin.create_topics([NewTopic(name, 1, 1) for name in missing])
    finally:
        await admin.close()
    consumer = aiokafka.AIOKafkaConsumer(
        "test1", bootstrap_servers=KAFKA_URL, group_id="warmup"
    )
    await consumer.start()
    try:
        deadline = time.monotonic() + 60
        while not consumer.assignment():
            assert time.monotonic() < deadline, "no partition assigned"
            await consumer.getmany(timeout_ms=200)
    finally:
        await consumer.stop()


@pytest.mark.asyncio
async def test_kafka(broker):
    topic = Topic(name="test1", consumer_count=1, auto_offset_reset="earliest")
    topic2 = Topic(
        name="test2",
        pause=True,
        enable_auto_commit=False,
        consumer_count=1,
        auto_offset_reset="earliest",
    )
    app = Oxalis(KAFKA_URL, default_topic=topic, timeout=1)
    await app.connect()
    x = 1
    y = 1
    task2_started = False
    end_ts = 0

    @app.register()
    async def task():
        nonlocal x
        await asyncio.sleep(0.1)
        x = 2

    @app.register()
    async def _():
        pass

    @app.register(topic=topic2)
    async def task2():
        nonlocal y, end_ts, task2_started
        task2_started = True
        await asyncio.sleep(5)
        end_ts = time.time()
        y = 2

    async def close():
        # Joining the group takes a varying time. Close while task2 is still running
        deadline = time.monotonic() + 30
        while not (x == 2 and task2_started) and time.monotonic() < deadline:
            await asyncio.sleep(0.1)
        app.close_worker()

    asyncio.ensure_future(close())

    for _ in range(10):
        await app.send_task(task)
    app.running = True
    app._run_worker()
    await asyncio.sleep(0.3)
    await app.send_task(task2)
    await app.work()
    assert x == 2
    assert y == 2

    app.test = True
    assert await task.delay() is None


async def test_force_close_cancels_batch_tasks():
    app = Oxalis(KAFKA_URL, pool=Pool(concurrency=1))
    started = []

    @app.register()
    async def task(i):
        started.append(i)
        await asyncio.sleep(60)

    messages = [
        types.SimpleNamespace(
            value=app.task_codec.encode(task, (i,), {}),
            offset=i,
            topic="t",
            partition=0,
        )
        for i in range(3)
    ]
    batches = Pool(concurrency=-1, timeout=None)
    batches.spawn(app._batch_consume(app.default_topic, None, messages))
    await asyncio.sleep(0.1)
    batches.force_close()
    await asyncio.wait_for(batches.wait_close(), 1)
    await asyncio.wait_for(app.pool.wait_close(), 1)
    assert len(started) == 1


class FakeConsumer:
    """Fail as told by `errors`: a list of (method, exception) used up in order"""

    def __init__(self, broker, *_, **__):
        self.broker = broker
        self.stopped = False
        broker.consumers.append(self)

    def _maybe_fail(self, method):
        errors = self.broker.errors
        if errors and errors[0][0] == method:
            raise errors.pop(0)[1]

    async def start(self):
        if self.broker.hang:
            await asyncio.sleep(60)
        self._maybe_fail("start")

    async def stop(self):
        self.stopped = True
        self._maybe_fail("stop")

    async def getmany(self, **_):
        await asyncio.sleep(0.01)
        if self.broker.messages:
            return {"tp": [self.broker.messages.pop(0)]}
        self._maybe_fail("getmany")
        return {}

    async def commit(self, offsets=None):
        assert not self.stopped
        if offsets is None:
            self.broker.commits.append("all")
            await self.broker.reachable.wait()
        else:
            self.broker.commits.append(next(iter(offsets.values())))

    def assignment(self):
        return []

    def pause(self, *_):
        pass

    resume = pause


@pytest.fixture
async def fake_broker(monkeypatch):
    broker = types.SimpleNamespace(
        errors=[],
        consumers=[],
        messages=[],
        commits=[],
        hang=False,
        reachable=asyncio.Event(),
    )
    broker.reachable.set()
    monkeypatch.setattr(
        aiokafka, "AIOKafkaConsumer", lambda *a, **k: FakeConsumer(broker, *a, **k)
    )
    return broker


def fake_app(**topic_kwargs):
    topic = Topic("t", **{"consumer_count": 1, **topic_kwargs})
    app = Oxalis("fake", timeout=0.05, default_topic=topic)
    app.running = True
    return app


def message(app, task, offset):
    return types.SimpleNamespace(
        value=app.task_codec.encode(task, (offset,), {}),
        offset=offset,
        topic="t",
        partition=0,
    )


async def wait_for(condition, timeout=5):
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "condition not met"
        await asyncio.sleep(0.005)


async def close(app):
    app.close_worker()
    await asyncio.wait_for(app.wait_close(), 2)


async def test_consumer_retries_after_errors(fake_broker):
    app = fake_app()
    got = []

    @app.register()
    async def task(i):
        got.append(i)

    fake_broker.errors += [
        ("start", ConnectionError("down")),
        ("start", ConnectionError("still down")),
        ("stop", ConnectionError("can't leave the group")),
        ("getmany", RuntimeError("coordinator error")),
    ]
    app._run_worker()
    await wait_for(lambda: not app.health)
    await wait_for(lambda: not fake_broker.errors and app.health)
    fake_broker.messages.append(message(app, task, 1))
    await wait_for(lambda: got == [1])
    # replaced consumers are closed and forgotten
    assert len(fake_broker.consumers) == 4
    assert [c.stopped for c in fake_broker.consumers] == [True] * 3 + [False]
    assert app.consumers == fake_broker.consumers[-1:]
    await close(app)


async def test_running_task_commits_before_consumer_is_replaced(fake_broker):
    app = fake_app(pause=True, enable_auto_commit=False)
    release = asyncio.Event()

    @app.register()
    async def task(_):
        await release.wait()

    fake_broker.messages.append(message(app, task, 7))
    fake_broker.errors.append(("getmany", RuntimeError("coordinator error")))
    app._run_worker()
    await wait_for(lambda: not app.health)
    assert not fake_broker.consumers[0].stopped
    release.set()
    await wait_for(lambda: app.health)
    assert fake_broker.commits == [8]
    assert fake_broker.consumers[0].stopped
    await close(app)


@pytest.mark.parametrize("same_topic", [True, False])
async def test_broken_consumer_is_not_hidden_by_another(
    fake_broker, monkeypatch, same_topic
):
    app = fake_app(consumer_count=2 if same_topic else 1)
    if not same_topic:
        app.topics.add(Topic("t", consumer_count=1))
    start = FakeConsumer.start

    async def second_fails(self):
        if self is not fake_broker.consumers[0]:
            raise ConnectionError("down")
        await start(self)

    monkeypatch.setattr(FakeConsumer, "start", second_fails)
    app._run_worker()
    await wait_for(lambda: not app.health)
    for _ in range(40):
        await asyncio.sleep(0.005)
        assert not app.health
    monkeypatch.undo()
    monkeypatch.setattr(
        aiokafka, "AIOKafkaConsumer", lambda *a, **k: FakeConsumer(fake_broker)
    )
    await wait_for(lambda: app.health)
    await close(app)


async def test_close_while_consumer_is_starting(fake_broker):
    app = fake_app()
    fake_broker.hang = True
    app._run_worker()
    await wait_for(lambda: fake_broker.consumers)
    await close(app)


async def test_stop_without_broker_does_not_block(fake_broker):
    app = fake_app()
    app.producer = types.SimpleNamespace(stop=lambda: asyncio.sleep(0))
    fake_broker.reachable.clear()
    fake_broker.errors.append(("getmany", RuntimeError("coordinator error")))
    app._run_worker()
    await wait_for(lambda: not app.health)
    await wait_for(lambda: app.health)
    old, new = fake_broker.consumers
    assert not old.stopped
    # the replaced consumer is stopped once the broker is back
    fake_broker.reachable.set()
    await wait_for(lambda: old.stopped and not app._stopping)

    fake_broker.reachable.clear()
    await close(app)
    await asyncio.wait_for(app.disconnect(), 2)
    assert not new.stopped
    # goes on in the background if the process does
    fake_broker.reachable.set()
    await wait_for(lambda: new.stopped and not app._stopping)


async def test_hanging_producer_does_not_block_disconnect(fake_broker):
    app = fake_app()
    reachable = asyncio.Event()
    app.producer = types.SimpleNamespace(stop=reachable.wait)
    app._run_worker()
    await wait_for(lambda: fake_broker.consumers)
    await close(app)
    await asyncio.wait_for(app.disconnect(), 2)
    assert fake_broker.consumers[0].stopped
    # neither cancelled nor forgotten
    assert len(app._stopping) == 1
    reachable.set()
    await wait_for(lambda: not app._stopping)
