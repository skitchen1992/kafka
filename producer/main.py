import os
from fastapi import FastAPI
from pydantic import BaseModel
from kafka import KafkaProducer
import json

app = FastAPI(title="Kafka Producer")

# Подключение к Kafka (kafka:29092 в Docker, localhost:9092 при локальном запуске)
KAFKA_SERVER = os.getenv("KAFKA_SERVER", "localhost:9092")
TOPIC = "errors"

producer = KafkaProducer(
    bootstrap_servers=[KAFKA_SERVER],
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)


class Message(BaseModel):
    code: int
    message: str
    details: str


@app.post("/errors")
def publish(message: Message):
    """Отправляет сообщение в Kafka"""
    producer.send(
        TOPIC,
        value={
            "code": message.code,
            "message": message.message,
            "details": message.details,
        },
    )
    producer.flush()
    return {"status": "ok"}
