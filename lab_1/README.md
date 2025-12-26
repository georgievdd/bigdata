# Лабораторная работа №1: Сбор данных

Сервис для сбора данных о полетах воздушных судов с использованием API OpenSky Network.

## Установка

```bash
cd lab_1
pip install -r requirements.txt
```

## Запуск

### Базовый запуск (вывод в терминал)
```bash
python collector.py
```

### С указанием интервала
```bash
python collector.py --interval 30
```

### Запись в файл
```bash
python collector.py --output file --file flights.json
```

### Ограничение по количеству итераций
```bash
python collector.py -n 5
```

### С географическим фильтром (Европа)
```bash
python collector.py --bbox 35.0 72.0 -25.0 45.0
```

### JSON формат вывода
```bash
python collector.py --format json
```

## Конфигурация

Можно настроить через `config.yaml`:

```yaml
api:
  base_url: "https://opensky-network.org/api"
  username: ""  # опционально
  password: ""  # опционально

collector:
  interval_seconds: 20  # минимум 20 секунд
  bounding_box: []  # [lat_min, lat_max, lon_min, lon_max]

output:
  mode: "terminal"  # или "file"
  file_path: "flights_data.json"
  format: "table"  # или "json"
```

## Переменные окружения

- `OPENSKY_USERNAME` - имя пользователя OpenSky
- `OPENSKY_PASSWORD` - пароль OpenSky

## Структура данных

Поля state vector:
- `icao24` - уникальный идентификатор ICAO
- `callsign` - позывной
- `origin_country` - страна происхождения
- `latitude`, `longitude` - координаты
- `baro_altitude` - барометрическая высота (м)
- `velocity` - скорость (м/с)
- `true_track` - курс (градусы)
- `vertical_rate` - вертикальная скорость (м/с)
- `category` - категория воздушного судна
