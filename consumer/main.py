from kafka import KafkaConsumer
import json

KAFKA_SERVER = "localhost:9092"
TOPIC = "messages"

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=[KAFKA_SERVER],
    auto_offset_reset="earliest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8")),
)

print("Слушаю Kafka, топик:", TOPIC)
print("-" * 40)

for message in consumer:
    print("Получено:", message.value)
