from kafka import KafkaConsumer
from kafka_config import BROKERS, TOPIC, consumer_kwargs

c = KafkaConsumer(TOPIC, bootstrap_servers=BROKERS,
                  group_id="speed-check", auto_offset_reset="earliest",
                  consumer_timeout_ms=15000, **consumer_kwargs())
print("Connected. Partitions:", c.partitions_for_topic(TOPIC))
for i, m in enumerate(c):
    print(m.value)
    if i >= 4:
        break