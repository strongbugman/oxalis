import os

# Defaults match docker-compose.test.yml. The redis database gets flushed!
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/15")
AMQP_URL = os.getenv("AMQP_URL", "amqp://oxalis:oxalis@localhost:5672/")
KAFKA_URL = os.getenv("KAFKA_URL", "localhost:9092")
