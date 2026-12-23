import asyncio
import time

import aiokafka
import pytest
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

from oxalis.kafka import Oxalis, Topic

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
    await asyncio.wait_for(consumer.start(), 60)
    await consumer.stop()


@pytest.mark.asyncio
async def test_kafka(broker):
    topic = Topic(name="test1", consumer_count=1)
    topic2 = Topic(name="test2", pause=True, enable_auto_commit=False, consumer_count=1)
    app = Oxalis(KAFKA_URL, default_topic=topic, timeout=1)
    await app.connect()
    x = 1
    y = 1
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
        nonlocal y, end_ts
        await asyncio.sleep(5)
        end_ts = time.time()
        y = 2

    async def close():
        await asyncio.sleep(3)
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
