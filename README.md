# Cafka — Kafka Producer и Consumer

Простой учебный проект: API для публикации сообщений в Kafka и консольный consumer.

## Запуск

### 1. Запустить Kafka (Docker)

```bash
docker compose up -d
```

Подождите ~10 секунд, пока Kafka запустится.

### 2. Установить зависимости (Poetry)

```bash
poetry install
```

### 3. Запустить Producer (API)

```bash
poetry run uvicorn producer.main:app --reload --port 8001
```

API: http://localhost:8001  
Документация: http://localhost:8001/docs

### 4. Запустить Consumer (в другом терминале)

```bash
poetry run python -m consumer.main
```

## Проверка

Отправьте сообщение через API:

```bash
curl -X POST http://localhost:8000/publish -H "Content-Type: application/json" -d '{"text": "Привет, Kafka!"}'
```

Сообщение появится в консоли consumer.
