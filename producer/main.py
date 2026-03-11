from fastapi import FastAPI
from pydantic import BaseModel
from kafka import KafkaProducer
import json

app = FastAPI(title="Kafka Producer")

# Подключение к Kafka (localhost:9092 при запуске вне Docker)
KAFKA_SERVER = "localhost:9092"
TOPIC = "messages"

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_SERVER],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)


class Message(BaseModel):
    text: str


@app.post("/publish")
def publish(message: Message):
    """Отправляет сообщение в Kafka"""
    producer.send(TOPIC, value={"text": message.text})
    producer.flush()
    return {"status": "ok", "message": message.text}

