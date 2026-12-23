# Changelog

## 0.7.0 (unreleased)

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
- `Pool.done_queue` is removed.

### Fixed

- AMQP works with aio-pika 9.4 and later.
- Workers and the beater start on Python 3.14.
- The master passes `SIGTERM` and `SIGINT` to its workers.
- A second signal stops waiting workers at once.
- Redis: the delay scheduler survives connection errors and moves messages atomically.
- Redis: several `PubsubQueue`s in one app all receive messages.
- Redis: a task timeout above 300 seconds is respected.
- Apps in one process no longer share the default pool, exchange and queue.
- `Pool` no longer keeps every finished future.

### Added

- AMQP: `Oxalis` accepts a url instead of a connection.
