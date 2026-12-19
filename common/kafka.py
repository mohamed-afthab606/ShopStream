import os
import uuid

from confluent_kafka import Consumer, Producer, TopicPartition

from common.events import canonical


def new_producer():
    return Producer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"),
        "enable.idempotence": True,
        "acks": "all",
        "delivery.timeout.ms": 10000,
        "message.max.bytes": 65536,
    })


def publish_many(producer, topic, events):
    acknowledgements = []
    count = 0
    for event in events:
        producer.produce(topic, key=event["user_id"], value=canonical(event),
                         on_delivery=lambda error, message: acknowledgements.append(error))
        count += 1
    remaining = producer.flush(12)
    if remaining or len(acknowledgements) != count or any(e is not None for e in acknowledgements):
        raise RuntimeError(f"Kafka delivery not acknowledged: {acknowledgements}")


def end_offsets(topic):
    consumer = Consumer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
        "group.id": f"shopstream-inspect-{uuid.uuid4()}",
        "enable.auto.commit": False,
    })
    try:
        metadata = consumer.list_topics(topic, timeout=10).topics[topic]
        if metadata.error:
            raise RuntimeError(str(metadata.error))
        return {
            partition: consumer.get_watermark_offsets(
                TopicPartition(topic, partition), timeout=10
            )[1] - 1 for partition in metadata.partitions
        }
    finally:
        consumer.close()
