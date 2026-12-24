import asyncio
import time
import uuid

import pytest
from redis.asyncio.client import Redis
from redis.exceptions import ConnectionError

import oxalis.redis
from oxalis.pool import Pool
from oxalis.redis import Oxalis, PubsubQueue, Queue

from .conftest import REDIS_URL


@pytest.fixture
async def redis():
    client = Redis.from_url(REDIS_URL)
    await client.flushdb()
    yield client
    await client.close()


async def run_for(app: Oxalis, seconds: float):
    app.running = True
    app._run_worker()
    asyncio.get_running_loop().call_later(seconds, app.close_worker)
    await app.work()


@pytest.mark.asyncio
async def test_redis(redis):
    app = Oxalis(redis)
    await app.connect()
    pubsub_queue = PubsubQueue("fanout", consumer_count=1)
    x = 1
    y = 1
    start_ts = time.time()
    end_ts = 0

    @app.register()
    async def task():
        nonlocal x
        await asyncio.sleep(0.1)
        x = 2

    @app.register()
    async def _():
        pass

    @app.register(queue=pubsub_queue)
    def task2():
        nonlocal y, end_ts
        end_ts = time.time()
        y = 2

    async def close():
        await asyncio.sleep(2)
        app.close_worker()

    asyncio.ensure_future(close())

    for _ in range(10):
        await app.send_task(task)
    app.running = True
    app._run_worker()
    await asyncio.sleep(0.3)
    start_ts = time.time()
    await app.send_task(task2.config(delay_timeout=0.5))
    await app.work()
    assert x == 2
    assert y == 2
    assert end_ts - start_ts > 0.4
    assert end_ts - start_ts < 1

    app.test = True
    assert await task.delay() is None


async def test_every_pubsub_queue_is_consumed(redis):
    app = Oxalis(redis, timeout=0.2)
    got = []

    @app.register(queue=PubsubQueue("a"))
    async def a():
        got.append("a")

    @app.register(queue=PubsubQueue("b"))
    async def b():
        got.append("b")

    async def send():
        await asyncio.sleep(0.5)
        for _ in range(3):
            await a.delay()
            await b.delay()

    await asyncio.gather(run_for(app, 1.5), send())
    assert sorted(got) == ["a"] * 3 + ["b"] * 3


async def test_scheduler_survives_connection_error(redis, monkeypatch):
    app = Oxalis(redis, timeout=0.2)
    got = []
    calls = 0
    zrangebyscore = redis.zrangebyscore

    @app.register()
    async def task():
        got.append(1)

    async def flaky(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ConnectionError("blip")
        return await zrangebyscore(*args, **kwargs)

    monkeypatch.setattr(redis, "zrangebyscore", flaky)
    await task.config(delay_timeout=0.1).delay()
    await run_for(app, 1.2)
    assert got == [1]
    assert await redis.zcard(app.delay_queue.name) == 0


async def test_delayed_task_of_other_app_is_kept(redis):
    app = Oxalis(redis, timeout=0.2)
    other = Oxalis(redis, timeout=0.2)
    got = []

    @app.register()
    async def mine():
        got.append(1)

    @other.register(queue=Queue("other"))
    async def theirs():
        pass

    # more foreign messages than one page must not starve our own
    for _ in range(120):
        await theirs.config(delay_timeout=0.01).delay()
    await mine.config(delay_timeout=0.1).delay()
    await run_for(app, 1.2)
    assert got == [1]
    assert await redis.zcard(app.delay_queue.name) == 120


async def test_config_is_per_call(redis):
    app = Oxalis(redis)

    @app.register()
    async def task(_=None):
        pass

    await asyncio.gather(
        task.config(delay_timeout=100).delay(),
        task.config(delay_timeout=200).delay(),
    )
    members = await redis.zrange(app.delay_queue.name, 0, -1, withscores=True)
    assert [round((ts - time.time()) / 100) for _, ts in members] == [1, 2]
    with pytest.raises(TypeError):
        await task.config(delay_timeout=50).delay(object())
    assert task.delay_timeout is None


async def test_task_timeout_can_exceed_pool_default(redis, monkeypatch):
    class ShortPool(Pool):
        def __init__(self, name="", limit=0, concurrency=100, timeout=0.3):
            super().__init__(name, limit, concurrency, timeout)

    monkeypatch.setattr(oxalis.redis, "Pool", ShortPool)
    app = Oxalis(redis, timeout=0.2)
    done = []

    @app.register(timeout=5)
    async def slow():
        await asyncio.sleep(0.8)
        done.append("slow")

    @app.register(timeout=0.1)
    async def limited():
        await asyncio.sleep(0.8)
        done.append("limited")

    await slow.delay()
    await limited.delay()
    await run_for(app, 1.5)
    assert done == ["slow"]


@pytest.mark.parametrize("scope", ["app", "task"])
async def test_pool_limits_concurrency(redis, scope):
    pool = Pool(concurrency=2, timeout=0.5)
    app = Oxalis(redis, timeout=0.2, pool=pool if scope == "app" else None)
    running = {"a": 0, "b": 0}
    peak = {"a": 0, "b": 0, "all": 0}
    done = []

    def add(name):
        @app.register(
            task_name=name,
            queue=Queue(name, consumer_count=5),
            pool=pool if scope == "task" and name == "a" else None,
        )
        async def task():
            running[name] += 1
            peak[name] = max(peak[name], running[name])
            peak["all"] = max(peak["all"], sum(running.values()))
            await asyncio.sleep(0.2)
            running[name] -= 1
            done.append(name)

        return task

    for task in (add("a"), add("b")):
        for _ in range(5):
            await task.delay()
    # Close early: received tasks still waiting for a slot must not get lost, and
    # the time they waited (longer than the timeout) must not count
    await run_for(app, 0.1)
    assert sorted(done) == ["a"] * 5 + ["b"] * 5
    if scope == "app":
        assert peak["all"] == 2
    else:
        assert (peak["a"], peak["b"]) == (2, 5)


async def test_default_pool_does_not_limit_queues(redis):
    app = Oxalis(redis, timeout=0.2)
    running = peak = 0

    @app.register(queue=Queue("wide", consumer_count=20))
    async def task():
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await asyncio.sleep(0.3)
        running -= 1

    for _ in range(20):
        await task.delay()
    await run_for(app, 0.2)
    assert peak == 20


async def test_delayed_message_is_kept_if_target_fails(redis):
    app = Oxalis(redis, timeout=0.2)
    got = []

    @app.register()
    async def task():
        got.append(1)

    await redis.set(task.queue.name, "not a list")
    await task.config(delay_timeout=0.01).delay()
    await asyncio.sleep(0.05)
    app.running = True
    await app._schedule_due_messages(100, 0.05)
    assert await redis.zcard(app.delay_queue.name) == 1
    await redis.delete(task.queue.name)
    await app._schedule_due_messages(100, 0.05)
    assert await redis.zcard(app.delay_queue.name) == 0
    assert await redis.llen(task.queue.name) == 1


class Proxy:
    """A proxy to redis, to simulate an outage"""

    def __init__(self):
        kwargs = Redis.from_url(REDIS_URL).connection_pool.connection_kwargs
        self.target = kwargs.get("host", "localhost"), kwargs.get("port", 6379)
        self.port = 0
        self.writers = set()

    async def start(self):
        self.server = await asyncio.start_server(self.serve, "127.0.0.1", self.port)
        self.port = self.server.sockets[0].getsockname()[1]

    def stop(self):
        self.server.close()
        for writer in self.writers:
            writer.transport.abort()
        self.writers.clear()

    async def serve(self, reader, writer):
        up_reader, up_writer = await asyncio.open_connection(*self.target)
        self.writers |= {writer, up_writer}
        await asyncio.gather(self.pipe(reader, up_writer), self.pipe(up_reader, writer))

    async def pipe(self, reader, writer):
        try:
            while data := await reader.read(65536):
                writer.write(data)
                await writer.drain()
        except OSError:
            pass
        finally:
            writer.close()


async def wait_for(condition, timeout=15):
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "condition not met"
        await asyncio.sleep(0.05)


async def test_consumers_survive_outage(redis):
    proxy = Proxy()
    await proxy.start()
    db = redis.connection_pool.connection_kwargs.get("db", 0)
    app = Oxalis(Redis(host="127.0.0.1", port=proxy.port, db=db), timeout=0.3)
    got = []

    @app.register()
    async def task(i):
        got.append(i)

    @app.register(queue=PubsubQueue("news"))
    async def news(i):
        got.append(i)

    app.running = True
    app._run_worker()
    work = asyncio.ensure_future(app.work())
    await task.delay("before")
    await wait_for(lambda: got == ["before"])

    proxy.stop()
    await wait_for(lambda: not app.health)
    # due during the outage, sent by an app with a working connection
    sender = Oxalis(redis)
    for t in (task, news):
        sender.register(task_name=t.name, queue=t.queue)(lambda i: None)
        await sender.tasks[t.name].config(delay_timeout=0.01).delay(t.name)
    await proxy.start()

    await wait_for(lambda: len(got) == 3)
    assert set(got) == {"before", task.name, news.name}
    await wait_for(lambda: app.health)
    app.close_worker()
    await asyncio.wait_for(work, 5)


async def test_delayed_pubsub_message_waits_for_subscriber(redis):
    app = Oxalis(redis, timeout=0.2)

    @app.register(queue=PubsubQueue("nobody"))
    async def task():
        pass

    await task.config(delay_timeout=0.01).delay()
    await asyncio.sleep(0.02)
    app.running = True
    await app._schedule_due_messages(100, 0.05)
    assert await redis.zcard(app.delay_queue.name) == 1
    async with redis.pubsub() as pubsub:
        await pubsub.subscribe(task.queue.name)
        await pubsub.get_message(timeout=1)
        await app._schedule_due_messages(100, 0.05)
    assert await redis.zcard(app.delay_queue.name) == 0


@pytest.mark.parametrize("same_score", [True, False])
async def test_backlog_is_not_scanned_every_time(redis, monkeypatch, same_score):
    app = Oxalis(redis, timeout=60)

    @app.register()
    async def mine():
        pass

    now = time.time()
    await redis.zadd(
        app.delay_queue.name,
        {
            uuid.uuid4().bytes + b'["other", [], {}]': now
            - 100
            - (0 if same_score else i)
            for i in range(250)
        },
    )
    fetched = 0
    zrangebyscore = redis.zrangebyscore

    async def spy(*args, **kwargs):
        nonlocal fetched
        page = await zrangebyscore(*args, **kwargs)
        fetched += len(page)
        return page

    monkeypatch.setattr(redis, "zrangebyscore", spy)
    app.running = True
    await app._schedule_due_messages(100, 0.05)
    assert 250 <= fetched <= 253  # each message once
    fetched = 0
    await mine.config(delay_timeout=0.01).delay()
    await asyncio.sleep(0.02)
    await app._schedule_due_messages(100, 0.05)
    assert fetched == 1
    assert await redis.llen(mine.queue.name) == 1
    assert await redis.zcard(app.delay_queue.name) == 250


async def test_blpop_ends_before_socket_timeout():
    def timeout(**kwargs):
        return Oxalis(Redis(**kwargs), timeout=5)._get_blpop_timeout()

    assert timeout(socket_timeout=5) == 2.5
    assert timeout(socket_timeout=60) == 5
    assert timeout(socket_timeout=None) == 5


async def test_queues_with_one_name_are_one_queue(redis, caplog):
    app = Oxalis(redis, timeout=0.2)
    running = 0
    peak = 0
    news = []

    async def work():
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await asyncio.sleep(0.05)
        running -= 1

    for i, count in enumerate((3, 2, 4)):
        app.register(task_name=f"t{i}", queue=Queue("same", consumer_count=count))(work)
    for i in range(2):
        app.register(task_name=f"news{i}", queue=PubsubQueue("same"))(
            lambda i=i: news.append(i)
        )
    for _ in range(4):
        for i in range(3):
            await app.tasks[f"t{i}"].delay()

    async def publish():
        await asyncio.sleep(0.2)
        await app.tasks["news0"].delay()
        await app.tasks["news1"].delay()

    publishing = asyncio.ensure_future(publish())
    await run_for(app, 1)
    await publishing
    assert await redis.llen(app.tasks["t0"].queue.name) == 0
    assert peak == 2
    assert sorted(news) == [0, 1]  # once each
    assert "different consumer counts" in caplog.text


async def test_pubsub_does_not_hide_broken_queue(redis, monkeypatch):
    app = Oxalis(redis, timeout=0.05)
    app.register(task_name="a", queue=Queue("same"))(lambda: None)
    app.register(task_name="b", queue=PubsubQueue("same"))(lambda: None)

    async def fail(*_, **__):
        raise ConnectionError("down")

    monkeypatch.setattr(redis, "blpop", fail)
    app.running = True
    app._run_worker()
    await wait_for(lambda: not app.health)
    for _ in range(40):
        await asyncio.sleep(0.01)
        assert not app.health
    app.close_worker()
    await asyncio.wait_for(app.wait_close(), 5)
