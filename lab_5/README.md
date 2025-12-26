# Лабораторная работа №5: Потоковая обработка данных

Отслеживание воздушных судов в заданной зоне с положительным ускорением в реальном времени с использованием Apache Spark Streaming.

## Архитектура

```
Pulsar (input) → Spark Streaming → Pulsar (output/alerts)
     ↑                                    ↓
Collector                          Alerts Consumer
```

## Задача

В реальном времени отслеживать воздушные суда, заходящие в заданную зону (область с координатами lat_min, lat_max, lon_min, lon_max) с положительным ускорением.

## Компоненты

- **Apache Spark** - платформа потоковой обработки (Web UI: порт 8082)
- **Apache Pulsar** - источник и приемник потоковых данных
- **ClickHouse** - хранилище данных (из предыдущих лаб)
- **Apache Flink** - пакетная обработка (из лаб 4)

## Установка и запуск

### 1. Запуск инфраструктуры
```bash
cd lab_5
docker-compose up -d
```

### 2. Проверка статуса
```bash
# Spark Master Web UI
curl http://localhost:8082

# Pulsar
docker exec pulsar bin/pulsar-admin brokers healthcheck
```

### 3. Установка зависимостей
```bash
pip install -r requirements.txt
```

## Запуск потоковой обработки

### Терминал 1: Запуск сбора данных
```bash
python collector.py --pulsar
```

### Терминал 2: Запуск Spark Streaming (упрощенный)
```bash
# Мониторинг Европы
python spark_streaming_simple.py \
    --lat-min 35.0 --lat-max 72.0 \
    --lon-min -25.0 --lon-max 45.0

# Мониторинг Москвы и окрестностей
python spark_streaming_simple.py \
    --lat-min 55.0 --lat-max 56.5 \
    --lon-min 36.5 --lon-max 38.5
```

### Терминал 3: Просмотр алертов
```bash
python alerts_consumer.py
```

## Параметры мониторинга

| Параметр | Описание | По умолчанию |
|----------|----------|--------------|
| `--lat-min` | Минимальная широта | 35.0 |
| `--lat-max` | Максимальная широта | 72.0 |
| `--lon-min` | Минимальная долгота | -25.0 |
| `--lon-max` | Максимальная долгота | 45.0 |
| `--input-topic` | Входной топик Pulsar | flights |
| `--output-topic` | Выходной топик Pulsar | zone-alerts |

## Примеры зон мониторинга

### Европа
```bash
--lat-min 35.0 --lat-max 72.0 --lon-min -25.0 --lon-max 45.0
```

### Москва
```bash
--lat-min 55.0 --lat-max 56.5 --lon-min 36.5 --lon-max 38.5
```

### Центральная Россия
```bash
--lat-min 50.0 --lat-max 60.0 --lon-min 30.0 --lon-max 50.0
```

### США (восточное побережье)
```bash
--lat-min 25.0 --lat-max 45.0 --lon-min -85.0 --lon-max -65.0
```

## Логика обработки

1. **Чтение из Pulsar** - получение потока данных о полетах
2. **Фильтрация по зоне** - отбор воздушных судов в заданном прямоугольнике
3. **Расчет ускорения** - сравнение текущей и предыдущей скорости
4. **Генерация алертов** - создание уведомлений для судов с положительным ускорением
5. **Запись в Pulsar** - отправка алертов в выходной топик

```python
# Псевдокод логики
if (aircraft.lat in [lat_min, lat_max] and
    aircraft.lon in [lon_min, lon_max] and
    aircraft.velocity > aircraft.prev_velocity):
    generate_alert(aircraft)
```

## Формат выходных данных (alerts)

```json
{
    "icao24": "abc123",
    "callsign": "SU1234",
    "origin_country": "Russia",
    "latitude": 55.75,
    "longitude": 37.62,
    "altitude": 10000,
    "velocity": 250.5,
    "acceleration": 2.3,
    "heading": 180,
    "collection_timestamp": 1703605200,
    "detected_at": "2024-12-26T15:00:00"
}
```

## Демонстрация данных в Pulsar

### Статистика топиков
```bash
# Входной топик
docker exec pulsar bin/pulsar-admin topics stats persistent://public/default/flights

# Выходной топик (алерты)
docker exec pulsar bin/pulsar-admin topics stats persistent://public/default/zone-alerts
```

### Просмотр сообщений
```bash
# Последние алерты
docker exec pulsar bin/pulsar-admin topics peek-messages \
    persistent://public/default/zone-alerts -n 5 -s alerts-viewer
```

## Spark Web UI

Откройте http://localhost:8082 для мониторинга:
- **Workers** - информация о воркерах
- **Running Applications** - запущенные приложения
- **Completed Applications** - завершенные приложения

## PySpark версия (альтернатива)

Для запуска полноценного PySpark Streaming:

```bash
# Требуется Java и Spark установленные локально
spark-submit \
    --packages io.streamnative.connectors:pulsar-spark-connector_2.12:3.4.0 \
    spark_streaming_job.py \
    --lat-min 35.0 --lat-max 72.0 \
    --lon-min -25.0 --lon-max 45.0
```

## Полезные команды

```bash
# Логи Spark Master
docker logs -f spark-master

# Логи Spark Worker
docker logs -f spark-worker

# Создать топик для алертов
docker exec pulsar bin/pulsar-admin topics create persistent://public/default/zone-alerts

# Список подписок на топик алертов
docker exec pulsar bin/pulsar-admin topics subscriptions persistent://public/default/zone-alerts
```

## Остановка

```bash
docker-compose down
```

С удалением всех данных:
```bash
docker-compose down -v
```
