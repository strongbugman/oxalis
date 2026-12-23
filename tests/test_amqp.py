import asyncio
import time
import uuid

import pytest
from aio_pika import Message, RobustConnection

from oxalis.amqp import Exchange, ExchangeType, Oxalis, Queue

from .conftest import AMQP_URL


@pytest.mark.asyncio
async def test_amqp():
    app = Oxalis(RobustConnection(AMQP_URL))
    e = Exchange(
        "test_exchange1",
        type=ExchangeType.X_DELAYED_MESSAGE,
        arguments={"x-delayed-type": ExchangeType.DIRECT},
    )
    q = Queue("test_queue", durable=False)
    app.register_queues([q])
    app.register_binding(q, e, "test")

    x = 1
    y = 1
    start_ts = time.time()
    end_ts = 0

    @app.register()
    async def task():
        nonlocal x
        x = 2

    @app.register(queue=q, exchange=e, routing_key="test", ack_later=True)
    def task2():
        nonlocal y, end_ts
        y = 2
        end_ts = time.time()

    async def close():
        await asyncio.sleep(1)
        app.close_worker()

    asyncio.ensure_future(close())
    await app.connect()

    await app.send_task(task)
    app.running = True
    app.on_worker_init()
    app._run_worker()
    await asyncio.sleep(0.3)
    await app.send_task(task2.config(**{"x-delay": 0.5 * 1000}))
    await app.work()
    assert x == 2
    assert y == 2
    assert end_ts - start_ts > 0.45


async def test_bad_message_is_not_requeued_forever():
    name = uuid.uuid4().hex
    exchange = Exchange(name, default_routing_key=name, auto_delete=True)
    queue = Queue(name, durable=False, auto_delete=True)
    # a url works too, it doesn't need an event loop
    app = Oxalis(AMQP_URL, timeout=0.5, default_exchange=exchange, default_queue=queue)
    received = []
    got = []

    @app.register()
    async def task():
        got.append(1)

    on_message = app._on_message

    async def spy(message):
        received.append(message.body)
        await on_message(message)

    app._on_message = spy
    await app.connect()
    exchange.set_channel(app.channel)
    for body in (b"garbage", b'["unknown", [], {}]'):
        await exchange.publish(Message(body), routing_key=name)
    await task.delay()
    app.running = True
    app._run_worker()
    asyncio.get_running_loop().call_later(1.5, app.close_worker)
    await app.work()
    assert got == [1]
    assert received.count(b"garbage") == 1
    assert received.count(b'["unknown", [], {}]') == 2


def test_unsettled_failure_is_refused():
    app = Oxalis(AMQP_URL)
    with pytest.raises(ValueError, match="never settled"):
        app.register(reject=False)(lambda: None)
    app.register(task_name="a", reject=False, ack_always=True)(lambda: None)
    app.register(task_name="b", reject=False, ack_later=False)(lambda: None)


async def test_apps_do_not_share_defaults():
    a, b = Oxalis(AMQP_URL, default_routing_key="a"), Oxalis(AMQP_URL)
    assert b.default_exchange.default_routing_key == "default"
    await a.pool.wait_close()
    assert b.pool.running
