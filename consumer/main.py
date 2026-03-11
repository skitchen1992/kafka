import os
import json
import threading
from contextlib import asynccontextmanager

from fastapi import FastAPI
from kafka import KafkaConsumer

from consumer.database import Error, get_session, init_db


KAFKA_SERVER = os.getenv("KAFKA_SERVER", "localhost:9092")
TOPIC = "errors"


def consume_and_store():
    """Фоновая задача: читает из Kafka и сохраняет в PostgreSQL"""
    try:
        consumer = KafkaConsumer(
            TOPIC,
            bootstrap_servers=[KAFKA_SERVER],
            group_id="errors-consumer-group",
            auto_offset_reset="earliest",
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            metadata_max_age_ms=5000,
        )
        print(f"Consumer подключён к Kafka ({KAFKA_SERVER}), ожидаю сообщения в топике '{TOPIC}'...")
    except Exception as e:
        print(f"Ошибка подключения к Kafka: {e}")
        return

    for msg in consumer:
        try:
            data = msg.value
            session = get_session()
            try:
                error = Error(
                    code=data["code"],
                    message=data["message"],
                    details=data["details"],
                )
                session.add(error)
                session.commit()
                print(f"Сохранено в БД: id={error.id}, code={data['code']}")
            finally:
                session.close()
        except Exception as e:
            print(f"Ошибка при сохранении: {e}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    thread = threading.Thread(target=consume_and_store, daemon=True)
    thread.start()
    yield


app = FastAPI(title="Kafka Consumer → PostgreSQL", lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/errors")
def list_errors():
    """Возвращает все ошибки из таблицы errors"""
    session = get_session()
    try:
        errors = session.query(Error).order_by(Error.time.desc()).all()
        return [
            {
                "id": e.id,
                "time": e.time.isoformat() if e.time else None,
                "code": e.code,
                "message": e.message,
                "details": e.details,
            }
            for e in errors
        ]
    finally:
        session.close()
