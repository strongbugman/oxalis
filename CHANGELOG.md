# Changelog

## 0.7.2 (2026-12-24)

### Fixed

- Redis: several `Queue` or `PubsubQueue` objects with the same name are one queue. Each had its own consumer, so
  `consumer_count` was exceeded and every pubsub message was executed once per object. If their `consumer_count`
  differs, the lowest is used and a warning is logged.
- Redis: a working `PubsubQueue` no longer hides a broken `Queue` with the same name from `health`.
- Kafka: if a client can't be stopped in time, `disconnect()` lets it finish in the background instead of leaving its
  connections open.

## 0.7.1 (2026-12-23)

### Fixed

- Kafka: consumers which can't start or get an error while consuming are replaced after `timeout` seconds, they
  stopped for good. Running tasks still commit their offsets first.
- Kafka: `health` is false while any consumer is broken.
- Kafka: a worker can be closed without a connection to the broker, it waited forever. Messages without a committed
  offset are delivered again, unsent messages of an idempotent producer are lost.

## 0.7.0 (2026-12-23)

### Breaking

- `aio-pika>=9.4.0` and `aiokafka>=0.10.0` are required.
- `Task.config()` returns a configured copy. Use its return value: `task.config(...).delay()`.
- AMQP: `register(reject=False)` without `ack_always=True` or `ack_later=False` raises `ValueError`.
  The message of a failed task was never settled and blocked the consumer.
- AMQP: messages that can't be decoded are rejected without requeue, messages for unknown tasks are
  requeued once. They were requeued forever.
- Redis: `Oxalis.pubsub` is removed, each `PubsubQueue` has its own connection.
- Redis: delayed messages for unknown tasks stay in the delay queue. They were dropped.
- Redis: delayed tasks need permission to run `EVAL`.
- `Pool.done_queue` is removed, `Pool(concurrency=0)` raises `ValueError`.
- Redis and Kafka: the concurrency of a `pool` passed to `Oxalis` is respected, it was ignored. Note that
  `Pool(timeout=60)` has a concurrency of 100. Without a `pool` there is no limit besides the queues' and topics' own.

### Fixed

- AMQP works with aio-pika 9.4 and later.
- AMQP: `delay()` fails after `timeout` seconds without a connection.
- Workers and the beater start on Python 3.14.
- The master passes `SIGTERM` and `SIGINT` to its workers.
- A second signal stops waiting workers at once, one signal to the process group is never counted twice.
- Redis: the delay scheduler survives connection errors and moves messages atomically.
- Redis: consumers resume after a connection error, they stopped for good.
- Redis: waiting for messages ends before the client's socket timeout, which is 5 seconds by default in recent
  redis-py versions. A message could get lost if both ended at the same time.
- Redis: delayed messages wait for a subscriber of their `PubsubQueue`, and a target which can't be written doesn't
  block others.
- Redis: a big backlog of delayed messages for unknown tasks doesn't slow down other delayed messages.
- Redis: several `PubsubQueue`s in one app all receive messages.
- Redis: a task timeout above 300 seconds is respected.
- Redis: `register(pool=...)` limits the concurrency of a task, it was ignored.
- AMQP: workers resume consuming after a connection or channel is lost, `health` is false while that fails.
- Apps in one process no longer share the default pool, exchange and queue.
- `Pool` no longer keeps every finished future.

### Added

- AMQP: `Oxalis` accepts a url instead of a connection.
