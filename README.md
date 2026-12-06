# High Load AI Service

Высоконагруженный сервис на Go для приёма и анализа потока метрик.

## Возможности

-   Приём метрик через `POST /metrics` (JSON: `timestamp`, `cpu`,
    `rps`).
-   Асинхронная обработка метрик с использованием каналов и goroutines.
-   Кэширование метрик в Redis с ограниченным TTL.
-   Аналитика на Go: rolling average и обнаружение аномалий методом
    Z-score.
-   Экспорт метрик для Prometheus, визуализация в Grafana и оповещения.
-   Развёртывание в Kubernetes (Minikube) и автоматическое
    масштабирование HPA по CPU.

## Технологии

Go, Redis, Prometheus, Grafana, Docker, Kubernetes, Helm, Minikube,
Locust.

## Локальный запуск

Запустить Redis:

``` bash
docker compose up -d redis
```

Запустить сервис:

``` bash
go run ./cmd/server
```

Основные HTTP-эндпоинты:

-   `GET /health` --- проверка работоспособности.
-   `GET /ready` --- проверка готовности.
-   `POST /metrics` --- отправка метрики.
-   `GET /analyze` --- получение результатов аналитики.

Пример отправки метрики:

``` bash
curl -X POST http://localhost:8080/metrics \
  -H "Content-Type: application/json" \
  -d '{"timestamp": 1718000000, "cpu": 45.5, "rps": 120}'
```

## Развёртывание в Kubernetes

Образ приложения должен быть доступен Minikube. Применить манифесты:

``` bash
kubectl apply -f k8s/
```

Проверить состояние:

``` bash
kubectl get pods
kubectl get svc
kubectl get hpa
```

Для локального доступа к сервису:

``` bash
kubectl port-forward svc/go-service 8081:80
```

После этого сервис доступен по адресу `http://localhost:8081`.

## Нагрузочное тестирование

Для нагрузочного тестирования используется Locust:

``` bash
locust -f loadtest/locustfile.py --host http://high-load.local:32100
```

В проекте проверялась нагрузка на уровне целевого показателя 1000 RPS.
Масштабирование HPA проверялось под нагрузкой; диапазон реплик --- от 2
до 5.

## Конфигурация

Параметры приложения задаются переменными окружения. Основные настройки:

-   `HTTP_ADDR` --- адрес HTTP-сервера.
-   `REDIS_ADDR`, `REDIS_PASSWORD`, `REDIS_DB` --- подключение к Redis.
-   `REDIS_POOL_SIZE` --- размер пула соединений Redis.
-   `ANALYTICS_WINDOW_SIZE` --- размер окна аналитики.
-   `ANOMALY_THRESHOLD` --- порог Z-score.
-   `METRIC_TTL_SECONDS` --- время хранения метрик в Redis.

Полный перечень параметров и значения по умолчанию находятся в
`configs/config.go`.

## Структура проекта

-   `cmd/server` --- запуск HTTP-сервера.
-   `configs` --- конфигурация приложения.
-   `internal/analytics` --- статистическая аналитика и детекция
    аномалий.
-   `internal/cache` --- работа с Redis.
-   `k8s` --- Kubernetes-манифесты.
-   `loadtest` --- сценарии Locust.
-   `tests` --- тесты.
