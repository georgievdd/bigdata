# Лабораторная работа №3: Хранение данных

Хранение данных в ClickHouse с передачей через Apache NiFi из Apache Pulsar.

## Архитектура

```
OpenSky API → Collector → Apache Pulsar → Apache NiFi → ClickHouse
```

## Компоненты

- **Apache Pulsar** - брокер сообщений (порт 6650)
- **ClickHouse** - колоночная СУБД (порт 8123 HTTP, 9000 Native)
- **Apache NiFi** - ETL платформа (порт 8443 HTTPS)

## Установка и запуск

### 1. Запуск всех сервисов
```bash
cd lab_3
docker-compose up -d
```

### 2. Проверка статуса
```bash
docker-compose ps
```

### 3. Дождитесь инициализации (1-2 минуты)
```bash
# Проверка ClickHouse
docker exec clickhouse clickhouse-client --query "SELECT 1"

# Проверка Pulsar
docker exec pulsar bin/pulsar-admin brokers healthcheck
```

## Настройка Apache NiFi

### Доступ к NiFi UI
1. Откройте https://localhost:8443/nifi
2. Логин: `admin`
3. Пароль: `adminpassword123`

### Создание потока данных (Dataflow)

#### Шаг 1: Добавить ConsumePulsar процессор
1. Перетащите "Processor" на канвас
2. Выберите `ConsumePulsar`
3. Настройте свойства:
   - **Pulsar Service URL**: `pulsar://pulsar:6650`
   - **Topics**: `persistent://public/default/flights`
   - **Subscription Name**: `nifi-clickhouse-subscription`
   - **Subscription Type**: `Shared`

#### Шаг 2: Добавить EvaluateJsonPath (опционально для извлечения полей)
1. Добавьте процессор `EvaluateJsonPath`
2. Настройте:
   - **Destination**: `flowfile-attribute`
3. Добавьте свойства для каждого поля JSON

#### Шаг 3: Добавить PutDatabaseRecord для ClickHouse
1. Добавьте процессор `PutDatabaseRecord`
2. Создайте DBCPConnectionPool:
   - **Database Connection URL**: `jdbc:clickhouse://clickhouse:8123/flights`
   - **Database Driver Class Name**: `com.clickhouse.jdbc.ClickHouseDriver`
   - **Database Driver Location**: `/opt/nifi/nifi-current/extensions/clickhouse-jdbc-0.4.6-all.jar`
   - **Database User**: `default`
3. Настройте PutDatabaseRecord:
   - **Record Reader**: JsonTreeReader
   - **Statement Type**: INSERT
   - **Table Name**: `states`
   - **Database Connection Pooling Service**: (созданный пул)

#### Шаг 4: Соединить процессоры
```
ConsumePulsar → EvaluateJsonPath → PutDatabaseRecord
```

#### Шаг 5: Запустить поток
1. Правый клик на каждом процессоре → Start
2. Или выделите все и нажмите Play

### Альтернатива: Использование Python скрипта

Если NiFi Pulsar NAR недоступен, можно использовать Python скрипт:

```bash
pip install clickhouse-connect pulsar-client
python pulsar_to_clickhouse.py
```

## Демонстрация сохранения данных

### Запуск сбора данных
```bash
python collector.py --pulsar -n 3
```

### Проверка данных в ClickHouse

```bash
# Подключение к ClickHouse
docker exec -it clickhouse clickhouse-client

# Просмотр таблиц
SHOW TABLES FROM flights;

# Количество записей
SELECT count() FROM flights.states;

# Последние записи
SELECT * FROM flights.states ORDER BY collection_timestamp DESC LIMIT 10;

# Статистика по странам
SELECT origin_country, count() as cnt
FROM flights.states
GROUP BY origin_country
ORDER BY cnt DESC
LIMIT 10;

# Уникальные самолеты
SELECT uniqExact(icao24) as unique_aircraft FROM flights.states;
```

### HTTP API ClickHouse
```bash
# Количество записей
curl "http://localhost:8123/?query=SELECT%20count()%20FROM%20flights.states"

# Данные в JSON
curl "http://localhost:8123/?query=SELECT%20*%20FROM%20flights.states%20LIMIT%205%20FORMAT%20JSON"
```

## Структура таблиц ClickHouse

### flights.states
Основная таблица для хранения состояний воздушных судов.

| Поле | Тип | Описание |
|------|-----|----------|
| collection_timestamp | DateTime | Время сбора данных |
| icao24 | String | ICAO24 идентификатор |
| callsign | String | Позывной |
| origin_country | String | Страна происхождения |
| latitude | Float64 | Широта |
| longitude | Float64 | Долгота |
| baro_altitude | Float64 | Барометрическая высота |
| velocity | Float64 | Скорость |
| category | Int8 | Категория воздушного судна |

### flights.hourly_category_stats
Агрегированная статистика (для Лаб 4).

## Полезные команды

```bash
# Логи NiFi
docker logs -f nifi

# Логи ClickHouse
docker logs -f clickhouse

# Перезапуск NiFi
docker-compose restart nifi

# Очистка данных
docker exec clickhouse clickhouse-client --query "TRUNCATE TABLE flights.states"
```

## Остановка

```bash
docker-compose down
```

С удалением всех данных:
```bash
docker-compose down -v
```
