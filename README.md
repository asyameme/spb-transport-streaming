# Мониторинг наземного транспорта Санкт-Петербурга в реальном времени

Учебный проект по **масштабируемой потоковой обработке данных**: живая карта наземного
транспорта города (автобусы, трамваи) поверх открытых данных
[ГКУ «Организатор перевозок»](https://transport.orgp.spb.ru/) (GTFS-Realtime, без API-ключа).

Конвейер: опрос API → Kafka → консьюмер → PostgreSQL → Web UI. Всё разворачивается
одной командой в docker-compose.

## Архитектура

```
transport.orgp.spb.ru (GTFS-RT, protobuf)
        │  poller — опрос каждые 10 с, декодирование, контракт VehicleMessage
        ▼
Kafka: топик vehicle-positions (6 партиций, ключ — route_id)
        │
        ▼  консьюмер, группа latest
PostgreSQL: latest_positions (текущее состояние — одна строка на машину, UPSERT)
        │
        ▼
Streamlit: карта города + метрики  —  http://localhost:8501
```

Рядом — kafka-ui (http://localhost:8787): топики, партиции, consumer-группы и лаг
в браузере.

Планируется (этап 3): PyFlink поверх того же топика — вторая consumer-группа
`processors` с оконными агрегациями и детекторами аномалий.

## Данные

- все ТС города в одном запросе: до ~3,5 тыс. машин в дневном пике, ~150–330 сообщений/с;
- реальные координаты обновляются примерно раз в минуту, встречаются «застывшие» машины —
  поэтому каждая точка на карте окрашена по свежести события:
  🟢 моложе 60 с · 🟠 до 300 с · 🔴 старше (порог `STALE_AFTER_SEC`).

## Стек

| Слой | Технология |
|---|---|
| Сбор | Python: requests, gtfs-realtime-bindings |
| Транспорт | Apache Kafka (KRaft, один брокер), confluent-kafka |
| Контракт | pydantic — `VehicleMessage` общий для продюсера и консьюмера |
| Хранилище состояния | PostgreSQL 17, psycopg2 (без ORM) |
| UI | Streamlit + folium, тайлы Esri Light Gray |
| Оркестрация | docker-compose, 6 сервисов |

## Запуск

Нужен только Docker Desktop.

```bash
cp .env.example .env      # вписать POSTGRES_PASSWORD
docker compose up -d --build
```

Через минуту (когда портал отдаст первый срез):

- **карта** — http://localhost:8501
- **kafka-ui** — http://localhost:8787

Остановка: `docker compose down`. Данные PostgreSQL живут в именованном томе
`pg_data` и переживают перезапуск; полное стирание — `down -v`.

## Как убедиться, что работает

1. **kafka-ui → Topics → vehicle-positions → Messages** — поток JSON-сообщений,
   пачками каждые ~10 с, партиции заполняются неровно (ключ = маршрут, маршруты
   разной популярности — это нормально).
2. **kafka-ui → Consumers → группа `latest`** — лаг около 0.
3. **Карта** — точки зеленеют в течение минуты после старта. Все точки красные =
   конвейер стоит (или портал недоступен — цвет дублирует индикатор здоровья).
4. База: `docker compose exec postgres psql -U postgres -c
   "SELECT count(*), max(updated_at) FROM latest_positions;"`

## Сообщение в топике

Контракт `VehicleMessage` (messages.py), ключ записи — `route_id`:

```json
{
  "vehicle_id": "22260",
  "label": "6240",
  "route_id": "2133",
  "lat": 59.978,
  "lon": 30.387,
  "speed": 13.9,
  "bearing": 283,
  "ts": 1796915348,
  "ingested_at": 1796915356
}
```

Ключ = маршрут, а не машина: все события маршрута попадают в одну партицию,
что даёт порядок внутри маршрута — он нужен будущим оконным агрегациям.
`ts` — время события (когда машина передала позицию), `ingested_at` — когда
поллер забрал срез (для метрики сквозной задержки).

## Локальная разработка (без контейнеров)

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env   # POSTGRES_PASSWORD

python -u producer.py      # терминал 1: API → Kafka
python -u consumer.py      # терминал 2: Kafka → PostgreSQL
streamlit run streamlit_app.py   # терминал 3: UI
```

Инфраструкуру (kafka, postgres, kafka-ui) при этом держит `docker compose up -d`;
свои процессы ходят на `localhost:9092` и `localhost:5432` (дефолты в config.py).

## Структура проекта

```
producer.py        опрос портала → protobuf → VehicleMessage → Kafka
consumer.py        группа latest: Kafka → UPSERT в latest_positions
messages.py        контракт VehicleMessage (pydantic)
config.py          настройки из окружения (.env)
streamlit_app.py   карта + метрики
initdb/            SQL-схема, применяется при первом старте тома postgres
certs/             SSL-бандл российского УЦ портала (verify=)
Dockerfile         общий образ трёх своих сервисов
docker-compose.yaml
```

## Решения, о которых спросят

- **Ключ партиционирования `route_id`, 6 партиций** — потолок параллелизма с запасом;
  порядок внутри маршрута для оконных агрегаций.
- **Порог свежести 300 с** — из анализа данных (95% машин свежее минуты, хвост до 20 мин).
- **UPSERT со щитом новизны** (`WHERE EXCLUDED.ts >= latest_positions.ts`) — порядок
  гарантирован только внутри партиции; смена машиной маршрута меняет партицию,
  условие не даст старому событию перезаписать новое.
- **Без ORM** — одна таблица состояния и один запрос; SQL прозрачен и объясним.
- **certs/ca_bundle.pem** — сертификат портала выдан российским УЦ (Минцифры),
  которого нет в стандартном питоновском наборе certifi; бандл добавляет его.
- **Консьюмер переживает плохие сообщения** — кривой JSON пропускается со счётчиком,
  процесс не падает.

## Источники

- Данные: ГКУ «Организатор перевозок» Санкт-Петербурга, transport.orgp.spb.ru
- Картографические тайлы: Esri World Light Gray Canvas
