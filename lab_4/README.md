# Лабораторная работа №4: Пакетная обработка данных

Подсчет уникальных воздушных судов по категориям с интервалом 1 час с использованием Apache Flink (Batch).

## Архитектура

```
ClickHouse (source) → Apache Flink (batch) → ClickHouse (sink)
```

## Задача

Подсчитать количество уникальных воздушных судов в воздухе для каждой категории с интервалом 1 час.

## Компоненты

- **Apache Flink** - платформа пакетной/потоковой обработки (Web UI: порт 8081)
- **ClickHouse** - источник и приемник данных
- **Apache Pulsar** - брокер сообщений (из предыдущих лаб)

## Установка и запуск

### 1. Запуск инфраструктуры
```bash
cd lab_4
docker-compose up -d
```

### 2. Проверка статуса
```bash
# Flink Web UI
curl http://localhost:8081/overview

# ClickHouse
docker exec clickhouse clickhouse-client --query "SELECT 1"
```

### 3. Установка зависимостей Python
```bash
pip install -r requirements.txt
```

## Запуск пакетной обработки

### Вариант 1: Упрощенный скрипт (рекомендуется)
```bash
python flink_batch_simple.py --ch-host localhost --ch-port 8123
```

### Вариант 2: PyFlink (требует установки Java)
```bash
python flink_batch_job.py --ch-host localhost --ch-port 8123
```

### Вариант 3: Через Flink Web UI
1. Откройте http://localhost:8081
2. Загрузите JAR-файл с заданием
3. Запустите задание

## Демонстрация результата

### Проверка результатов в ClickHouse

```bash
docker exec -it clickhouse clickhouse-client
```

```sql
-- Просмотр агрегированных данных
SELECT * FROM flights.hourly_category_stats
ORDER BY hour DESC, unique_aircraft_count DESC
LIMIT 20;

-- Суммарная статистика по категориям
SELECT
    category,
    sum(unique_aircraft_count) as total_aircraft,
    avg(unique_aircraft_count) as avg_per_hour,
    max(unique_aircraft_count) as max_per_hour
FROM flights.hourly_category_stats
GROUP BY category
ORDER BY total_aircraft DESC;

-- Статистика по часам
SELECT
    hour,
    sum(unique_aircraft_count) as total_aircraft,
    count(DISTINCT category) as categories_count
FROM flights.hourly_category_stats
GROUP BY hour
ORDER BY hour DESC
LIMIT 24;
```

## Категории воздушных судов

| Category | Описание |
|----------|----------|
| 0 | No information |
| 1 | No ADS-B emitter category |
| 2 | Light (< 15500 lbs) |
| 3 | Small (15500-75000 lbs) |
| 4 | Large (75000-300000 lbs) |
| 5 | High vortex large |
| 6 | Heavy (> 300000 lbs) |
| 7 | High performance |
| 8 | Rotorcraft |
| 9 | Glider/sailplane |
| 10 | Lighter-than-air |
| 11 | Parachutist/skydiver |
| 12 | Ultralight/hang-glider |
| 13 | Reserved |
| 14 | Unmanned aerial vehicle |
| 15 | Space/transatmospheric |
| 16 | Surface emergency vehicle |
| 17 | Surface service vehicle |
| 18 | Point obstacle |
| 19 | Cluster obstacle |
| 20 | Line obstacle |

## Flink Web UI

Откройте http://localhost:8081 для мониторинга:
- **Overview** - общий статус кластера
- **Running Jobs** - запущенные задания
- **Completed Jobs** - завершенные задания
- **Task Managers** - информация о TaskManager'ах

## Логика агрегации

```sql
SELECT
    toStartOfHour(collection_timestamp) as hour,
    category,
    uniqExact(icao24) as unique_aircraft_count
FROM flights.states
WHERE category IS NOT NULL
GROUP BY hour, category
```

## Полезные команды

```bash
# Логи Flink JobManager
docker logs -f flink-jobmanager

# Логи Flink TaskManager
docker logs -f flink-taskmanager

# Перезапуск Flink
docker-compose restart flink-jobmanager flink-taskmanager

# Очистка результатов
docker exec clickhouse clickhouse-client --query "TRUNCATE TABLE flights.hourly_category_stats"
```

## Остановка

```bash
docker-compose down
```

С удалением всех данных:
```bash
docker-compose down -v
```
