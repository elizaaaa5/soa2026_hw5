# Online Cinema: Event Streaming + Analytics Pipeline

Система обработки событий для аналитики онлайн-кинотеатра с использованием Kafka, ClickHouse и PostgreSQL.

## Архитектура

```
Movie Service (Producer) → Kafka → ClickHouse → Aggregation Service → PostgreSQL
                                    ↓                                    ↓
                                  Grafana                            S3 (MinIO)
```

### Компоненты

- **Movie Service** — генерация и публикация событий в Kafka
- **Kafka Cluster** — 2 брокера с репликацией, Schema Registry
- **ClickHouse** — хранение raw-событий и агрегация
- **Aggregation Service** — вычисление бизнес-метрик
- **PostgreSQL** — хранение готовых агрегатов
- **Grafana** — визуализация метрик
- **MinIO** — S3-совместимое хранилище для экспорта

## Быстрый старт

### Запуск всех сервисов

```bash
docker-compose up -d
```

### Проверка статуса

```bash
docker-compose ps
```

### Просмотр логов

```bash
docker-compose logs -f movie-service
docker-compose logs -f aggregation-service
```

## Сервисы и порты

| Сервис | Порт | Описание |
|--------|------|----------|
| Movie Service | 8000 | HTTP API для публикации событий |
| Aggregation Service | 8001 | API для агрегации и экспорта |
| Grafana | 3000 | Дашборды (admin/admin) |
| MinIO Console | 9002 | S3-хранилище (minioadmin/minioadmin) |
| ClickHouse | 8123, 9000 | HTTP и Native порты |
| PostgreSQL | 5432 | База агрегатов |
| Kafka | 19092, 19093 | Брокеры |
| Schema Registry | 8081 | Реестр схем |

## API Endpoints

### Movie Service (Port 8000)

#### Публикация события

```bash
curl -X POST http://localhost:8000/events \
  -H "Content-Type: application/json" \
  -d '{
    "user_id": "user_001",
    "movie_id": "movie_001",
    "event_type": "VIEW_STARTED",
    "device_type": "DESKTOP",
    "session_id": "session_001",
    "progress_seconds": 0
  }'
```

#### Публикация batch событий

```bash
curl -X POST http://localhost:8000/events/batch \
  -H "Content-Type: application/json" \
  -d '[
    {"user_id": "user_001", "movie_id": "movie_001", "event_type": "VIEW_STARTED", "device_type": "MOBILE", "session_id": "session_001", "progress_seconds": 0},
    {"user_id": "user_001", "movie_id": "movie_001", "event_type": "VIEW_FINISHED", "device_type": "MOBILE", "session_id": "session_001", "progress_seconds": 5400}
  ]'
```

#### Статус генератора

```bash
curl http://localhost:8000/generator/status
```

### Aggregation Service (Port 8001)

#### Запуск агрегации

```bash
# За вчера
curl -X POST http://localhost:8001/aggregate

# За конкретную дату
curl -X POST "http://localhost:8001/aggregate?target_date=2026-04-20"
```

#### Получение метрик

```bash
curl http://localhost:8001/metrics/2026-04-20
```

## Схема события (Avro)

```json
{
  "type": "record",
  "name": "MovieEvent",
  "namespace": "com.cinema.events",
  "fields": [
    {"name": "event_id", "type": "string"},
    {"name": "user_id", "type": "string"},
    {"name": "movie_id", "type": "string"},
    {"name": "event_type", "type": {"type": "enum", "name": "EventType", 
      "symbols": ["VIEW_STARTED", "VIEW_FINISHED", "VIEW_PAUSED", "VIEW_RESUMED", "LIKED", "SEARCHED"]}},
    {"name": "timestamp", "type": "long", "logicalType": "timestamp-millis"},
    {"name": "device_type", "type": {"type": "enum", "name": "DeviceType", 
      "symbols": ["MOBILE", "DESKTOP", "TV", "TABLET"]}},
    {"name": "session_id", "type": "string"},
    {"name": "progress_seconds", "type": ["null", "int"], "default": null}
  ]
}
```

## Бизнес-метрики

### DAU (Daily Active Users)
Количество уникальных пользователей за день.

### Среднее время просмотра
Средний `progress_seconds` для событий `VIEW_FINISHED`.

### Топ фильмов
Рейтинг фильмов по количеству просмотров.

### Конверсия просмотра
Доля `VIEW_FINISHED` от `VIEW_STARTED`.

### Retention D1, D7
Доля пользователей, вернувшихся через 1 и 7 дней.

## Grafana Dashboards

Доступны по адресу: http://localhost:3000 (admin/admin)

### Панели:
1. **Retention Cohort Heatmap** — когортный анализ retention
2. **DAU** — ежедневные активные пользователи
3. **Conversion Rate** — конверсия просмотра
4. **Top 10 Movies** — топ фильмов по просмотрам
5. **Avg Watch Time** — среднее время просмотра
6. **DAU Trend** — тренд DAU за 30 дней
7. **Device Distribution** — распределение по устройствам

## Тестирование

### Запуск интеграционных тестов

```bash
docker-compose --profile test up test-runner
```

### Локальный запуск тестов

```bash
cd tests
pip install -r requirements.txt
pytest test_pipeline.py -v -s
```

## Выбор ключа партиционирования

**Выбран ключ: `user_id`**

**Обоснование:**
1. **Порядок событий пользователя** — все события одного пользователя попадают в одну партицию, сохраняя хронологический порядок
2. **Аналитические запросы** — большинство запросов фильтруются по `user_id` (DAU, retention)
3. **Справедливое распределение** — пользователи распределены равномерно, обеспечивая баланс нагрузки
4. **Сессионная целостность** — события одной сессии (просмотр фильма) всегда в одной партиции

Альтернатива `movie_id` не подходит, так как популярные фильмы создали бы "горячие" партиции.

## Структура проекта

```
.
├── docker-compose.yml          # Основной compose файл
├── schemas/
│   └── movie_events.avsc       # Avro схема
├── movie_service/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app/
│       ├── main.py             # FastAPI приложение
│       ├── models.py           # Pydantic модели
│       ├── kafka_producer.py   # Kafka продюсер
│       └── generator.py        # Генератор событий
├── aggregation_service/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── app/
│       ├── main.py             # FastAPI приложение
│       ├── config.py           # Конфигурация
│       ├── clickhouse_client.py
│       ├── postgres_client.py
│       ├── s3_exporter.py
│       └── aggregation_service.py
├── clickhouse/
│   └── init.sql                # Инициализация БД
├── postgres/
│   └── init.sql                # Инициализация БД
├── grafana/
│   ├── provisioning/
│   │   ├── datasources/
│   │   └── dashboards/
│   └── dashboards/
│       └── cinema_analytics.json
└── tests/
    ├── Dockerfile
    ├── requirements.txt
    └── test_pipeline.py
```

## Отказоустойчивость

### Kafka
- 2 брокера с репликацией
- Topic: `replication.factor=2`, `min.insync.replicas=1`
- Продюсер: `acks=all`, exponential backoff retry

### ClickHouse
- MergeTree с партиционированием по месяцам
- Автоматическая перекладка через Materialized View

### PostgreSQL
- Идемпотентная запись (UPSERT)
- Retry при ошибках

### S3 Export
- Повторный экспорт перезаписывает файл
- Логирование ошибок

## Переменные окружения

### Movie Service
- `KAFKA_BOOTSTRAP_SERVERS` — Kafka брокеры
- `SCHEMA_REGISTRY_URL` — URL Schema Registry
- `KAFKA_TOPIC` — Топик для событий
- `GENERATOR_ENABLED` — Включить генератор (true/false)
- `GENERATOR_INTERVAL` — Интервал генерации (секунды)

### Aggregation Service
- `CLICKHOUSE_HOST` — Хост ClickHouse
- `CLICKHOUSE_PORT` — Порт ClickHouse
- `POSTGRES_HOST` — Хост PostgreSQL
- `AGGREGATION_INTERVAL` — Интервал агрегации (секунды)
- `S3_ENDPOINT` — Endpoint S3

## Остановка

```bash
docker-compose down
```

С сохранением данных:
```bash
docker-compose down -v
```
