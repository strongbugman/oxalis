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
