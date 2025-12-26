# Лабораторная работа №2: Интеграция с Apache Pulsar

Сервис сбора данных о полетах с интеграцией Apache Pulsar для обработки потоков данных в реальном времени.

## Архитектура

```
OpenSky API → Collector → Apache Pulsar → Consumer
```

## Установка

```bash
cd lab_2
pip install -r requirements.txt
```

## Запуск Apache Pulsar

### Через Docker Compose
```bash
docker-compose up -d
```

Это запустит:
- Apache Pulsar на порту 6650 (бинарный протокол) и 8080 (HTTP API)
- Pulsar Manager на порту 9527 (веб-интерфейс)

### Проверка статуса
```bash
docker exec pulsar bin/pulsar-admin brokers healthcheck
```

## Запуск сервиса сбора данных

### С отправкой в Pulsar
```bash
python collector.py --pulsar
```

### Через конфигурационный файл
```bash
python collector.py -c config.yaml
```

## Демонстрация данных

### Вариант A: Через pulsar-admin
```bash
# Просмотр статистики топика
docker exec pulsar bin/pulsar-admin topics stats persistent://public/default/flights

# Просмотр последних сообщений
docker exec pulsar bin/pulsar-admin topics peek-messages persistent://public/default/flights -n 5 -s flight-consumer
```

### Вариант B: Через consumer (Python)
```bash
python consumer.py
```

Опции consumer:
```bash
python consumer.py --url pulsar://localhost:6650 --topic persistent://public/default/flights
python consumer.py -n 100  # Получить только 100 сообщений
```

### Вариант C: Через Pulsar Manager
1. Откройте http://localhost:9527
2. Настройте подключение к Pulsar (Service URL: http://pulsar:8080)
3. Перейдите в Topics → persistent://public/default/flights

## Конфигурация

```yaml
pulsar:
  enabled: true
  service_url: "pulsar://localhost:6650"
  topic: "persistent://public/default/flights"
```

## Полезные команды

```bash
# Список топиков
docker exec pulsar bin/pulsar-admin topics list public/default

# Создать топик вручную
docker exec pulsar bin/pulsar-admin topics create persistent://public/default/flights

# Удалить топик
docker exec pulsar bin/pulsar-admin topics delete persistent://public/default/flights

# Статистика подписок
docker exec pulsar bin/pulsar-admin topics subscriptions persistent://public/default/flights
```

## Остановка

```bash
docker-compose down
```

С удалением данных:
```bash
docker-compose down -v
```
