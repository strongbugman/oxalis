<p>
<a href="https://pypi.org/project/oxalis/">
    <img src="https://badge.fury.io/py/oxalis.svg" alt="Package version">
</a>
</p>

# Oxalis  

Distributed async task/job queue, like Celery for `asyncio` world

## Feature

* Redis, AMQP(RabbitMQ etc.) and Kafka support
* Task timeout and concurrency limit support
* Delayed task(Both Redis and RabbitMQ) support
* Cron task/job beater
* Built-in coroutine pool with concurrency and time limit

## Install

```pip install oxalis```

Workers are started with `fork`, so Windows is not supported.

## Example with Redis backend

Define task:
```python
import os

from redis.asyncio.client import Redis
from oxalis.redis import Oxalis


oxalis = Oxalis(Redis(host=os.getenv("REDIS_HOST", "redis")))

@oxalis.register()
async def hello_task():
    print("Hello oxalis")
```

Run worker(consumer):
```python
oxalis.run_worker_master()
```

```shell
python ex.py
INFO:oxalis:Registered Task: <Task(hello_task)>
INFO:oxalis:Run worker: <Oxalis(pid-101547)>...
INFO:oxalis:Run worker: <Oxalis(pid-101548)>...
INFO:oxalis:Run worker: <Oxalis(pid-101549)>...
INFO:oxalis:Run worker: <Oxalis(pid-101550)>...
INFO:oxalis:Run worker: <Oxalis(pid-101551)>...
INFO:oxalis:Run worker: <Oxalis(pid-101552)>...
INFO:oxalis:Run worker: <Oxalis(pid-101554)>...
```

Run client(producer):
```python
import asyncio

async def main():
    await oxalis.connect()
    for i in range(10):
        await hello_task.delay()
        await hello_task.config(delay_timeout=1).delay()  # delay execution after 1s
    await oxalis.disconnect()

asyncio.run(main())
```

`config()` returns a configured copy of the task, the registered task itself is not changed.

Stop the worker with `SIGTERM` or `SIGINT` to the master process: workers finish their running tasks first.
A second signal forces them to stop and may lose messages.

Run cron beater:
```python
from oxalis.beater import Beater

beater = Beater(oxalis)

beater.register("*/1 * * * *", hello_task)
beater.run()
```
```shell
python exb.py 
INFO:oxalis:Beat task: <Task(hello_task)> at <*/1 * * * *> ...
```

Cron expressions are evaluated in **UTC**, not in the local time zone: `0 9 * * *` runs at 18:00 in Tokyo.

## TaskCodec

The `TaskCodec` will encode/decode task args, default codec will use `json`

Custom task codec:
```python
from oxalis.base import TaskCodec

class MyTaskCodec(TaskCodec):
    @classmethod
    def encode(
        cls,
        task: Task,
        task_args: tp.Sequence[tp.Any],
        task_kwargs: tp.Dict[str, tp.Any],
    ) -> bytes:
        ...

    @classmethod
    def decode(cls, content: bytes) -> TaskCodec.MESSAGE_TYPE:
        ...



oxalis = Oxalis(Redis(host=os.getenv("REDIS_HOST", "redis")), task_codec=MyTaskCodec())
...
```


## Task pool

The `pool` parameter limits how many tasks one worker process runs at the same time, and sets the default task timeout

Custom pool:

```python
from redis.asyncio.client import Redis
from oxalis.redis import Oxalis
from oxalis.pool import Pool

oxalis = Oxalis(Redis(host=os.getenv("REDIS_HOST", "redis")), pool=Pool(concurrency=10, timeout=60))
```

* For Redis task, each queue is also limited by its `consumer_count`, the lower limit wins. Without a `pool` only `consumer_count` applies
* For AMQP task, oxalis use AMQP's QOS to limit worker concurrency(`pool`'s concurrency will be -1 which means the pool's concurrency will not be limited)
* `asyncio.TimeoutError` will be raised if one task is timeout
* Every worker process has owned limited pool


Specified one task timeout limit:
```python
@oxalis.register(queue=custom_queue, timeout=10)
async def custom_task():
    print("Hello oxalis")
```

## Custom hook

Oxalis defined some hook API for inherited subclass:
```python
class MyOxalis(Oxalis):
    def on_worker_init(self):
        # will be called before worker started
        pass

    def on_worker_close(self):
        # will be called after worker closed
        pass
```

Some API can be rewritten or inherited for custom usage, eg:
```python
import sentry_sdk

class MyOxalis(Oxalis):
    async def exec_task(self, task: Task, *task_args, **task_kwargs):
        """
        capture exception to sentry
        """
        try:
            await super().exec_task(task, *task_args, **task_kwargs)
        except Exception as e:
            sentry_sdk.capture_exception(e)
```


## Redis Backend Detail

Oxalis use redis's `list` and `pubsub` structure as a message queue

### Queue

Custom queue:
```python
from oxalis.redis import Queue, PubsubQueue

custom_queue = Queue("custom")
bus_queue = PubsubQueue("bus")
```

Register task:
```python
@oxalis.register(queue=custom_queue)
def custom_task():
    print("Hello oxalis")

@oxalis.register(queue=bus_queue)
def bus_task():
    print("Hello oxalis")
```

* For task producer, the task will send to specified queue when call `task.delay()`
* For task consumer, oxalis will listen those queues and receive task from them

### Concurrency limit

All limits are per worker process, the lowest one wins:

```python
# all tasks together
oxalis = Oxalis(client, pool=Pool(concurrency=10))

# all tasks of one queue, default is 3
custom_queue = Queue("custom", consumer_count=5)

# one task, its pool replaces the app's pool
@oxalis.register(queue=custom_queue, pool=Pool(concurrency=1))
async def custom_task():
    print("Hello oxalis")
```

Queues with the same name are one queue. If their `consumer_count` differs, the lowest is used.

A received task which waits for its pool still occupies a place of its queue. Give a slow, limited task its own queue
to not block others.

### Delayed task

Support by redis [zset](https://redis.com/ebook/part-2-core-concepts/chapter-6-application-components-in-redis/6-4-task-queues/6-4-2-delayed-tasks/)

Apps can share a delay queue only if their task names are unique, otherwise one app takes the tasks of the other.
Set a different `delay_queue_name` if you can't guarantee that. A delayed message whose task is unknown to a worker stays in the queue for other apps,
so delete such messages by hand (`ZREM`) after removing a task for good.

A delayed message for a `PubsubQueue` waits until there is a subscriber. Messages which can't be moved are checked again
every `timeout` seconds or less often.

### Reconnect

Consumers retry every `timeout` seconds after a connection error. Meanwhile `health` is false and the worker doesn't update
`HEARTBEAT_FILE_PATH`, which can be used as a liveness probe. A `PubsubQueue` misses messages published during the outage.

##  AMQP Backend Detail


### Custom Queue and Exchange

Oxalis using AMQP's way to define Exchange, Queue and their bindings

```python
import asyncio
import logging
import time

from oxalis.amqp import Exchange, ExchangeType, Oxalis, Pool, Queue

e = Exchange("test")
q = Queue("test", durable=False)
e2 = Exchange("testfanout", type=ExchangeType.FANOUT)
q2 = Queue("testfanout", durable=False)


oxalis = Oxalis("amqp://root:letmein@rabbitmq:5672/")
oxalis.register_binding(q, e, "test")
oxalis.register_binding(q2, e2, "")
oxalis.register_queues([q, q2])


@oxalis.register(exchange=e, routing_key="test")
async def task1():
    await asyncio.sleep(1)
    print("hello oxalis")


@oxalis.register(exchange=e2)
async def task2():
    await asyncio.sleep(10)
    print("hello oxalis")

```

* An `aio_pika.RobustConnection` is accepted instead of the url. On Python 3.14 it can only be created inside a running event loop
* For producer, task `oxalis.register`  defined one task message will send to which exchange(by routing key)
* For consumer, `register_queues` defined which queues oxalis will listened
* Task routing defined by bindings

### Concurrency limit

Oxalis use AMQP's QOS to limit worker concurrency(Task's `ack_later` should be true), so coroutine pool's concurrency should not be limited.

Custom queue QOS:
```python
oxalis = Oxalis("amqp://root:letmein@rabbitmq:5672/", default_queue=Queue("custom",consumer_prefetch_count=10))
...
fanout_queue = Queue("testfanout", durable=False, consumer_prefetch_count=3)
oxalis.register_queues([fanout_queue])
...
```

### Custom task behavior

Define task how to perform `ack` and `reject` 

```python
# always ack even task failed(raise exception)
@oxalis.register(ack_always=True, reject=False)
async def task2():
    await asyncio.sleep(10)
    print("hello oxalis")

#  reject with requeue when task failed
@oxalis.register(reject_requeue=True)
async def task2():
    await asyncio.sleep(10)
    print("hello oxalis")
```

* A failed task's message is rejected without requeue by default
* `reject=False` needs `ack_always=True` or `ack_later=False`
* A message that can't be decoded is rejected without requeue, one for an unknown task is requeued once (not at all if it was already redelivered for another reason). Configure a dead letter exchange to keep them

### Reconnect

With a url or `RobustConnection`, a worker reconnects, declares its queues and exchanges again and resumes consuming.
Tasks which were running when the connection was lost are delivered again, so they should be idempotent.
`task.delay()` raises an exception, after `timeout` seconds at the latest, while there is no connection.

### Delayed task

Support by RabbitMq's [plugin](https://blog.rabbitmq.com/posts/2015/04/scheduling-messages-with-rabbitmq)

## Kafka Backend Detail

```python
from oxalis.kafka import Oxalis, Topic

oxalis = Oxalis("kafka:9092", default_topic=Topic("tasks", auto_offset_reset="earliest"))
```

Extra `Topic` arguments are passed to `aiokafka.AIOKafkaConsumer`. Its default `auto_offset_reset="latest"` makes a new
consumer group skip tasks sent before its first worker started, use `"earliest"` to run them.

### Reconnect

`aiokafka` reconnects by itself while a consumer is running. A consumer which can't start or gets an error is replaced after
`timeout` seconds, meanwhile `health` is false and the worker doesn't update `HEARTBEAT_FILE_PATH`. The worker itself exits
if there is no broker when it starts. A worker closed without a broker can't commit, so some tasks may run again.

## Development

Install [uv](https://docs.astral.sh/uv/) first.

```shell
make brokers   # start Redis, RabbitMQ and Kafka with docker compose
make test      # lint, type check and tests
make format    # fix lint errors and format the code
make test-all  # run the tests on all supported Python versions
make brokers-down
```

`REDIS_URL`, `AMQP_URL` and `KAFKA_URL` point the tests to other brokers. The Redis database is flushed.
