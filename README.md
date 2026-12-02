# MetricFlow

MetricFlow — учебный REST-сервис потоковой аналитики телеметрии IoT-устройств на Go, разработанный в рамках итогового проекта курса по высоконагруженным системам.

Сервис принимает показатели CPU и RPS, рассчитывает скользящее среднее, прогнозирует следующее значение и выявляет аномалии методом Z-score. Состояние и кэш результатов хранятся в Redis. Обработка выполняется через goroutines и channels.

## Используемые технологии

| Технология | Версия | Назначение |
|---|---|---|
| Go | 1.27.4 | HTTP-сервис и статистическая аналитика |
| go-redis/v9 | 9.7.3 | Хранение состояния и кэширование |
| Prometheus Client Go | 1.20.5 | Метрики приложения |
| klauspost/compress | 1.20.2 | Транзитивная зависимость для сжатия данных |
| Redis | 7.0.15 / 8.2 / 8.10.3 (локальный стенд, Docker и CI, Kubernetes) | Общее состояние устройств |
| Python | 3.12.10 | Нагрузочные и вспомогательные скрипты |
| Locust | 2.47.0 | Нагрузочное тестирование |
| Docker / Docker Compose | Docker Engine 29.1.3 | Сборка и запуск контейнеров |
| Minikube | 1.39.0 | Локальный кластер Kubernetes |
| Kubernetes | 1.37.0 | Оркестрация контейнеров |
| Helm | | Развертывание компонентов Kubernetes |
| Traefik | | Ingress-контроллер |
| GitHub Actions | | Автоматизация сборки, тестирования и публикации образа |
| Prometheus | 3.15.1 | Сбор метрик |
| Grafana | 13.3.0 | Визуализация метрик |
| Alertmanager | | Обработка оповещений |
| pprof | В составе Go | Профилирование CPU и памяти |

## REST API

| Метод | Маршрут | Назначение | HTTP-код |
|---|---|---|---|
| POST | `/analyze` | Прием телеметрии и расчет аналитики | 200 |
| GET | `/analyze?device_id=iot-001` | Последний результат анализа устройства | 200 |
| GET | `/healthz` | Работоспособность процесса | 200 |
| GET | `/readyz` | Готовность к обработке запросов, включая доступность Redis | 200 |
| GET | `/metrics` | Метрики Prometheus | 200 |

Пример входного JSON (`Content-Type: application/json`):

```json
{
  "device_id": "iot-001",
  "timestamp": "2026-11-30T10:00:00Z",
  "cpu": 45.7,
  "rps": 1250
}
```

Все поля обязательны. `device_id` — идентификатор длиной 1–64 символа (латинские буквы, цифры, `-`, `_`, `.`); `timestamp` — RFC3339, `cpu` — число от 0 до 100, `rps` — от 0 до 1 млрд. Максимальный размер тела запроса — 4096 байт.

Ответ содержит идентификатор устройства, время измерения, номер события, размеры окон, признак готовности аналитики, статистику CPU/RPS, прогноз и признаки аномалий. POST возвращает результат после фиксации в Redis; GET — последний результат в том же формате.

Ошибки возвращаются в JSON с полем `error`: 400 — некорректные данные, 404 — устройство или маршрут не найден, 405 — неподдерживаемый метод, 413 — превышен размер запроса, 415 — неверный Content-Type, 429 — превышен лимит, 503 — сервис временно недоступен, 504 — тайм-аут, 500 — внутренняя ошибка.

Контракт API: [`docs/openapi.yaml`](docs/openapi.yaml). Примеры HTTP-запросов: [`requests.http`](requests.http).

## Архитектура

```mermaid
flowchart TD
    Client["IoT-устройства / генератор нагрузки"]
    subgraph App["MetricFlow"]
        API["REST API — net/http"]
        Limiter["Rate Limiter"]
        Queue["Очередь — Channel"]
        Workers["Worker Pool — Goroutines"]
        Analytics["Rolling Average / Z-score"]
        Store["Redis Store — CAS"]
        Metrics["/metrics"]
        API --> Limiter
        Limiter -->|POST| Queue --> Workers --> Analytics --> Store
        Limiter -->|GET| Store
        Store -->|При отсутствии кэша| Analytics
        API -.-> Metrics
        Workers -.-> Metrics
        Store -.-> Metrics
    end
    Client --> API
    Store <--> Redis[("Redis — state и cache")]
    Prometheus["Prometheus"] -->|Scrape| Metrics
    Grafana["Grafana"] --> Prometheus
```

Для каждого устройства хранится кольцевой буфер из 51 измерения. Скользящее среднее по последним 50 значениям используется как прогноз следующего. Дополнительная точка позволяет восстановить результат Z-score по предыдущим 50 значениям.

Z-score рассчитывается по формуле `z = (x − μ) / σ` с использованием алгоритма Welford (деление на N). Аномалия фиксируется при |z| > 2 хотя бы для одной метрики. При нулевой дисперсии изменение значения считается аномалией. Детекция начинается с 51-го события. Внешние ML-библиотеки не используются.

POST передается через ограниченный канал в пул goroutines. Записи синхронизируются внутри экземпляра по хэшу `device_id`, между экземплярами — через атомарный Compare-and-Set (CAS) в Redis на Lua. При конфликте используется актуальное состояние; число повторов ограничено. Бинарные буферы переиспользуются.

Состояние (до 835 байт полезной нагрузки на устройство) хранится без TTL, кэш JSON — с TTL. При промахе GET восстанавливает результат и заполняет кэш, если состояние не изменилось. Политика `volatile-lru` вытесняет кэш, сохраняя состояние; при исчерпании памяти основными данными запись может завершиться ошибкой.

События обрабатываются в порядке фиксации в Redis. Повторный POST считается новым событием. При неопределенном результате записи автоматический повтор не выполняется.

Rate Limiter использует алгоритм token bucket и применяется к GET/POST `/analyze` в пределах одного экземпляра. Служебные маршруты не расходуют его токены.

## Конфигурация и запуск

Настройки приложения хранятся в `config.json`. Шаблон — [`config.example.json`](config.example.json). Если файл отсутствует, приложение использует переменные окружения и значения по умолчанию.

| Параметр JSON | Переменная окружения | По умолчанию |
|---|---|---|
| `http_addr` | `HTTP_ADDR` | `:8080` |
| `pprof_addr` | `PPROF_ADDR` | `127.0.0.1:6060` |
| `request_timeout` | `REQUEST_TIMEOUT` | `3s` |
| `redis.addr` | `REDIS_ADDR` | `127.0.0.1:6379` |
| `redis.password` | `REDIS_PASSWORD` | пусто |
| `redis.db` | `REDIS_DB` | `0` |
| `redis.prefix` | `REDIS_PREFIX` | `metricflow:v1:` |
| `redis.pool_size` | `REDIS_POOL_SIZE` | `32` |
| `redis.timeout` | `REDIS_TIMEOUT` | `500ms` |
| `processing.workers` | `WORKERS` | `16` |
| `processing.queue_size` | `QUEUE_SIZE` | `2048` |
| `processing.cas_retries` | `CAS_RETRIES` | `32` |
| `cache.enabled` | `CACHE_ENABLED` | `true` |
| `cache.ttl` | `CACHE_TTL` | `60s` |
| `rate_limit.enabled` | `RATE_LIMIT_ENABLED` | `false` |
| `rate_limit.rps` | `RATE_LIMIT_RPS` | `1000` |
| `rate_limit.burst` | `RATE_LIMIT_BURST` | `5000` |

### Локальный запуск

Требуются Go 1.27.4 или более новая совместимая версия и доступный экземпляр Redis. На Windows (PowerShell):

```powershell
Copy-Item config.example.json config.json
```

В `config.json` укажите адрес и пароль Redis. При использовании общего состояния параметры `redis.prefix`, `cache.enabled` и `cache.ttl` должны совпадать у экземпляров.

```powershell
go mod download
go run -buildvcs=false ./cmd/metricflow
```

Сервис доступен по адресу `http://localhost:8080`. Для проверки готовности используется `/readyz`. Для заполнения окна перед проверкой аномалий можно выполнить `powershell -ExecutionPolicy Bypass -File .\scripts\seed.ps1`, затем отправить запросы из `requests.http`.

Файл `config.json` с локальными настройками и паролем Redis исключен из Git. HTTP API предназначен для доверенного учебного стенда; доступ извне требует настройки защиты на уровне инфраструктуры.

### Запуск в Docker

На машине с Docker и Compose:

```bash
docker compose up -d --build
docker compose ps
curl -fsS http://127.0.0.1:8080/readyz
```

Compose запускает сервис и отдельный Redis во внутренней сети. Redis использует постоянный том, AOF, ограничение памяти 256 МБ и политику `volatile-lru`. HTTP-порт доступен на loopback хоста, pprof в контейнере отключен. Образ собирается в несколько этапов с использованием финального образа `scratch` и непривилегированного пользователя.

### Развертывание в Kubernetes

MetricFlow развертывается в отдельном namespace `metricflow` двухузлового кластера Minikube. Для внешнего доступа используется Traefik, для автоматического масштабирования — HPA и Metrics Server. Redis устанавливается через Helm-чарт Bitnami в конфигурации standalone (StatefulSet с PVC).

| Файл | Назначение |
|---|---|
| [`deployment.yaml`](k8s/deployment.yaml) | Развертывание MetricFlow, ресурсы, переменные окружения, проверки работоспособности и аннотации Prometheus |
| [`service.yaml`](k8s/service.yaml) | Внутренний доступ к репликам MetricFlow |
| [`ingress.yaml`](k8s/ingress.yaml) | Маршрутизация HTTP-запросов через Traefik |
| [`hpa.yaml`](k8s/hpa.yaml) | Автоматическое масштабирование от 2 до 5 реплик при целевой загрузке CPU 70% |
| [`redis-values.yaml`](k8s/redis-values.yaml) | Конфигурация Helm-чарта Redis: постоянное хранилище, AOF, лимит памяти и политика вытеснения |
| [`redis-metrics-values.yaml`](k8s/monitoring/redis-metrics-values.yaml) | Дополнительная конфигурация Redis Exporter |
| [`alertmanager-values.yaml`](k8s/monitoring/alertmanager-values.yaml) | Настройка Alertmanager и Prometheus |
| [`alerts.yaml`](k8s/monitoring/alerts.yaml) | Правило оповещения при обнаружении аномалий |

Конфигурации дашбордов Grafana находятся в каталоге [`k8s/monitoring/dashboards`](k8s/monitoring/dashboards). Для развертывания используется Docker-образ из GHCR. Пароль Redis передается через Kubernetes Secret. При обновлении общего Prometheus настройки других приложений сохраняются отдельно от конфигурации MetricFlow.

#### Развертывание приложения

Команды выполняются из корневого каталога репозитория на машине с Minikube и Helm. Используется существующий кластер с Traefik и стандартным StorageClass.

```bash
minikube start
minikube addons enable metrics-server
minikube kubectl -- get nodes
minikube kubectl -- get ingressclass

helm repo add bitnami https://charts.bitnami.com/bitnami
helm repo update
helm upgrade --install redis bitnami/redis \
  --namespace metricflow --create-namespace \
  -f k8s/redis-values.yaml --wait

minikube kubectl -- apply -f k8s/deployment.yaml -f k8s/service.yaml
minikube kubectl -- apply -f k8s/ingress.yaml -f k8s/hpa.yaml
minikube kubectl -- rollout status deployment/metricflow -n metricflow
minikube kubectl -- get pods,svc,ingress,hpa -n metricflow
```

Для доступа через Ingress запустите перенаправление порта:

```bash
minikube kubectl -- port-forward -n kube-system svc/traefik 8083:80
```

В другом терминале проверьте `curl -fsS http://127.0.0.1:8083/healthz` и `curl -fsS http://127.0.0.1:8083/metrics`. Для доступа с рабочей станции укажите адрес сетевого интерфейса Ubuntu VM в параметре `--address`.

Для мониторинга используются существующие Prometheus и Grafana. При обновлении Helm-релиза Prometheus к его текущей конфигурации добавляются `k8s/monitoring/alertmanager-values.yaml` и `k8s/monitoring/alerts.yaml`. Для Redis Exporter применяется дополнительный файл `k8s/monitoring/redis-metrics-values.yaml` вместе с основным `k8s/redis-values.yaml`. Дашборды импортируются из каталога `k8s/monitoring/dashboards`.

## Тестирование

Модульные и интеграционные тесты проверяют аналитику, HTTP API, конкурентную обработку, CAS, TTL, восстановление кэша, согласованность экземпляров, метрики и Rate Limiter. Тесты Redis используют отдельные префиксы ключей.

Полный локальный прогон (при доступном Redis и настроенном `config.json`):

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\test-local.ps1
```

На Linux: `bash scripts/test-local.sh` (для Race Detector требуется C-компилятор). Отчеты сохраняются в `reports/`, исполняемые файлы — в `bin/`. Race Detector на Windows выполняется при наличии GCC, в CI — обязательно.

Отдельный запуск проверки аналитики и бенчмарков:

```powershell
go run ./cmd/verify-analytics
go test -buildvcs=false -run '^$' -bench '.' -benchmem -count=3 ./...
```

Аналитика проверяется на трех синтетических потоках (стационарный, трендовый, сезонный), по три seed на сценарий и 5000 событий на запуск. Первые 50 событий исключаются из оценки. Прогноз считается точным при относительной ошибке не более 10% одновременно для CPU и RPS.

### Нагрузочное тестирование

Встроенный генератор поддерживает POST и GET, целевую интенсивность, длительность, число workers и устройств. При запущенном приложении:

```powershell
go run -buildvcs=false ./cmd/loadtest -mode post -rps 1100 -duration 5m -workers 100 -devices 100 -min-rps 1000 -min-success 0.99 -max-p95-ms 50
```

Отчет содержит успешный RPS, ошибки, пропуски генератора, Mean, P50, P95 и P99. Задержки HTTP измеряются от отправки до чтения ответа; отдельно измеряется задержка до отправки. Успешность учитывает все запланированные запросы, включая пропуски. Задания, задержанные более 250 мс до отправки, отбрасываются.

Параметр `-anomaly-stats` включает оценку обнаружения искусственно сгенерированных аномалий в POST-ответах. События заполнения окна и ошибочные ответы учитываются отдельно.

Основной сценарий Locust — [`scripts/locustfile.py`](scripts/locustfile.py). Запуск на Windows (PowerShell):

```powershell
py -m pip install -r load/requirements.txt
New-Item -ItemType Directory -Force reports | Out-Null
$env:METRICFLOW_REQUESTS_PER_USER = "11"
$env:METRICFLOW_ANOMALY_REPORT = "reports/local-locust-1100rps.json"
py -m locust -f scripts/locustfile.py `
    --host http://localhost:8080 `
    --autostart `
    --web-host 127.0.0.1 `
    --users 100 `
    --spawn-rate 100 `
    --run-time 5m `
    --html reports/local-locust-1100rps.html `
    --csv reports/local-locust-1100rps
```

Для нагрузки 500 RPS задается `METRICFLOW_REQUESTS_PER_USER=5`, для 1100 RPS — `11` (по умолчанию), в обоих случаях при 100 пользователях. Для кластерных испытаний используется внешний адрес `http://192.168.179.129:8083` на испытательном стенде. `METRICFLOW_DEVICE_PREFIX` задает префикс устройств, `METRICFLOW_ANOMALY_REPORT` — путь к JSON-отчету в однопроцессном запуске. Фактическая интенсивность определяется по результатам теста. На Linux используется тот же сценарий с `python3 -m locust` и переменными окружения.

Дополнительный сценарий [`load/locustfile.py`](load/locustfile.py) предназначен для POST, GET и смешанной нагрузки без оценки качества обнаружения аномалий. Его параметры — `LOAD_MODE`, `TARGET_RPS`, `LOAD_USERS` (соответствует `--users`) и `DEVICE_PREFIX`. Для GET устройства предварительно заполняются скриптом `load/seed.py` с тем же префиксом.

### Сравнение кэширования

Для сравнения GET с включенным и отключенным кэшем используется одинаковый набор устройств, одинаковая нагрузка и Redis. При включенном кэше с TTL `15m` подготовьте данные:

```powershell
python load/seed.py --devices 100 --count 51 --prefix load
go run -buildvcs=false ./cmd/loadtest -mode get -prefix load -rps 1000 -duration 30s -workers 100 -devices 100
```

Повторите тот же GET-тест с `cache.enabled=false` после перезапуска сервиса, сохраняя состояние Redis. Для воспроизводимости сравниваются несколько чередующихся пар запусков с одинаковым прогревом. Перед очередным запуском с кэшем его необходимо заполнить; hit ratio проверяется по метрикам. Эффект рассчитывается относительно средней задержки без кэша.

## CI/CD

Workflow [`ci.yml`](.github/workflows/ci.yml) запускается вручную через GitHub Actions на Ubuntu. Он поднимает изолированный Redis и выполняет:

- проверку зависимостей, форматирования и `go vet`;
- автоматизированные тесты, покрытие кода, Race Detector, fuzzing и проверку качества аналитики;
- бенчмарки, сборку Linux-бинарника и Docker-образа, контроль размера образа (менее 300 МБ);
- HTTP-проверки двух контейнеров, общего состояния, отказа и восстановления Redis, Rate Limiter и короткий нагрузочный тест;
- информационное сканирование зависимостей и сохранение отчетов в артефакт `metricflow-reports`.

После успешного прохождения всех обязательных проверок на ветке `main` или `master` проверенный Docker-образ автоматически публикуется в GHCR. Тег определяется файлом `VERSION`. Кластерное развертывание и полноценные нагрузочные испытания выполняются отдельно.

## Мониторинг

Prometheus собирает HTTP-метрики, показатели аналитики, очереди, CAS, Redis и Go Runtime через `/metrics`. Примеры запросов для Grafana в Kubernetes (метрики Docker Swarm собираются отдельно по job `metricflow-swarm`):

| Показатель | PromQL |
|---|---|
| Успешные POST, RPS | `sum(rate(metricflow_http_requests_total{namespace="metricflow",app="metricflow",job="kubernetes-pods",route="/analyze",method="POST",status="200"}[1m]))` |
| Ошибки HTTP в секунду | `sum(rate(metricflow_http_requests_total{namespace="metricflow",app="metricflow",job="kubernetes-pods",route="/analyze",status=~"[45].."}[1m]))` |
| P95 POST, мс | `1000 * histogram_quantile(0.95, sum by (le) (rate(metricflow_http_request_duration_seconds_bucket{namespace="metricflow",app="metricflow",job="kubernetes-pods",route="/analyze",method="POST"}[1m])))` |
| Аномалии за минуту | `sum(increase(metricflow_anomalies_total{namespace="metricflow",app="metricflow",job="kubernetes-pods"}[1m]))` |
| Глубина очереди | `sum(metricflow_queue_depth{namespace="metricflow",app="metricflow",job="kubernetes-pods"})` |
| Конфликты CAS в секунду | `sum(rate(metricflow_cas_conflicts_total{namespace="metricflow",app="metricflow",job="kubernetes-pods"}[1m]))` |
| Cache hit ratio, % | `100 * sum(rate(metricflow_cache_lookups_total{namespace="metricflow",app="metricflow",job="kubernetes-pods",outcome="hit"}[1m])) / clamp_min(sum(rate(metricflow_cache_lookups_total{namespace="metricflow",app="metricflow",job="kubernetes-pods"}[1m])), 1e-9)` |
| Ошибки Redis в секунду | `sum(rate(metricflow_redis_operations_total{namespace="metricflow",app="metricflow",job="kubernetes-pods",outcome="error"}[1m]))` |

`metricflow_last_observation` содержит последнюю телеметрию, средние, прогнозы и Z-score по каждой реплике. Счетчики учитывают все аномалии, а журнал — не более одного примера в секунду на экземпляр. Условие предупреждения: `sum(increase(metricflow_anomalies_total{namespace="metricflow",app="metricflow"}[1m])) > 5`.

Для локального профилирования доступен отдельный порт pprof:

```powershell
go tool pprof -top 'http://127.0.0.1:6060/debug/pprof/profile?seconds=30'
go tool pprof -top -inuse_space 'http://127.0.0.1:6060/debug/pprof/heap?gc=1'
```

## Производительность

### Конфигурация испытательного стенда

Локальный стенд: Windows (Intel Core i7-11700, 16 логических процессоров), Redis на Ubuntu VM. Приложение, Go Loadtest и Locust запускались на Windows.

Кластерный стенд: Ubuntu 24.04.5 LTS под VMware Workstation, 8 vCPU, 16 ГБ оперативной памяти. Двухузловой Minikube, Redis, Prometheus, Grafana и Alertmanager. Генераторы нагрузки запускались на Windows, доступ к MetricFlow осуществлялся через перенаправление порта на Ingress-контроллер Traefik (`8083:80`).

В основных нагрузочных испытаниях кэш включен, Rate Limiter выключен. Испытания проведены 30.11–01.12.2026.

### Нагрузочное тестирование

| Показатель (Go Loadtest, Windows) | POST, 1000 RPS | POST, 1100 RPS (1.0.1) |
|---|---:|---:|
| Длительность | 60 с | 300 с |
| Устройства | 1 | 100 |
| Workers | 100 | 100 |
| Успешные запросы | 60 000 | 330 000 |
| Ошибки / пропуски | 0 / 0 | 0 / 0 |
| Успешность | 100% | 100% |
| Фактический RPS (округлено) | 1000,00 | 1100,00 |
| Средняя задержка, мс | 0,844 | 1,326 |
| P95, мс | 1,080 | 2,481 |
| P99, мс | 2,976 | 4,454 |

Дополнительные контрольные испытания версии 1.0.1:

| Среда | Генератор | Целевой RPS | Успешных запросов | P99, мс |
|---|---|---:|---:|---:|
| Windows | Locust | 1100 | 328 465 | 26 |
| Kubernetes | Go Loadtest | 500 | 149 864 | 17,86 |
| Kubernetes | Go Loadtest | 1100 | 329 980 | 10,41 |
| Kubernetes | Locust | 500 | 152 241 | 31 |
| Kubernetes | Locust (аномалии) | 1100 | 329 446 | 35 |

При целевой нагрузке 500 RPS в течение 300 с HPA увеличил количество реплик с двух до четырех (максимальная зафиксированная загрузка CPU — 133% от requests при целевом уровне 70%). В тесте Go Loadtest успешно обработано 149 864 запроса без HTTP-ошибок, генератор пропустил 136 запланированных запросов. Фактическая интенсивность — 499,55 RPS, P99 — 17,86 мс.

### Результаты оптимизации

| Показатель | До | После |
|---|---:|---:|
| Последовательная обработка с Redis, мкс/оп | 1242,77 | 193,25 |
| Аллокации при конкурентной записи одного устройства, allocs/op | 232 | 27 |
| Выделяемая память в том же бенчмарке, Б/оп | 26 781 | 1868 |
| Среднее время POST при 1000 RPS, мс | 3,269 | 0,844 |
| P99 POST при 1000 RPS, мс | 45,135 | 2,976 |
| CPU по 30-секундному профилю, с | 4,92 | 2,49 |
| Heap после GC, КБ | 5125,11 | 2663,79 |

Микробенчмарки — медианы трех прогонов. POST сравнивается при 1000 RPS, 60 с и одном устройстве. CPU и Heap — выборочные оценки pprof. В одном контрольном GET-эксперименте (1000 RPS, 30 с, 100 устройств) средняя задержка снизилась с 1,384 до 0,680 мс при включении кэша (−50,9%). В Kubernetes при 500 RPS средняя задержка GET снизилась на 18,28%, P95 — на 41,21%, P99 — на 33,39%. Эффект зависит от условий испытания.

### Качество аналитики и регрессия

Все локальные автоматизированные проверки пройдены. В контрольном CI-прогоне 30.11.2026 для версии 1.0.1 успешно завершены 131 тест и подтест, Race Detector, 9 сценариев проверки качества аналитики и контейнерные проверки (3000 из 3000 запросов в нагрузочном тесте CI). Размер опубликованного Docker-образа — 16 716 825 байт (16,72 МБ).

| Показатель | Локально | CI |
|---|---:|---:|
| Общее покрытие кода | 78,9% | 78,8% |
| Покрытие аналитического модуля | 100% | 100% |
| Fuzz-итерации | 540 997 | 334 824 |

| Показатель (9 синтетических экспериментов) | Результат |
|---|---:|
| Сгенерировано / оценено событий | 45 000 / 44 550 |
| Точность прогноза CPU и RPS одновременно | 98,51–98,95% |
| Accuracy обнаружения аномалий | 90,81–92,10% |
| Recall | 100% |
| False Positive Rate | 7,97–9,27% |
| Precision | 8,82–10,11% |

Низкая Precision связана с редкостью аномалий и числом ложных срабатываний. Результаты относятся к синтетическим данным.

## Дополнительно. Развертывание в Docker Swarm

MetricFlow 1.0.1 развернут в двухузловом кластере Docker Swarm на AWS EC2 (Europe, Frankfurt). Используется тот же контейнерный образ из GHCR, что и в Kubernetes.

| Параметр | Manager | Worker |
|---|---|---|
| ОС | Amazon Linux 2023 | Ubuntu 24.04.5 LTS |
| CPU | 2 vCPU | 2 vCPU |
| RAM | 916 МиБ | 909 МиБ |
| Docker Engine | 25.0.18 | 29.1.3 |
| Компоненты | MetricFlow, Redis, Metrics Bridge, Redis Exporter | MetricFlow |

Конфигурация развертывания — [`swarm/stack.yaml`](swarm/stack.yaml). Две реплики MetricFlow размещаются на разных узлах (`max_replicas_per_node: 1`). Для взаимодействия сервисов используется Overlay Network, для балансировки запросов — Routing Mesh. Конфигурация Redis включает AOF, постоянный том и политику вытеснения `volatile-lru`. Пароли хранятся в Docker Secrets.

Для развертывания необходим предварительно созданный двухузловой кластер Docker Swarm с одним управляющим и одним рабочим узлом.

Развертывание на Manager из корневого каталога репозитория:

```bash
sudo bash swarm/scripts/deploy.sh
sudo bash swarm/scripts/smoke.sh
sudo bash swarm/scripts/status.sh
```

### Мониторинг

Используются Prometheus, Grafana и Alertmanager, развернутые в локальном Minikube. Metrics Bridge обеспечивает автоматическое обнаружение реплик и доступ к метрикам каждого экземпляра MetricFlow.

Конфигурация мониторинга, правила оповещений и два дашборда Grafana находятся в каталоге [`swarm/monitoring/`](swarm/monitoring/).

Автоматизированные тесты Metrics Bridge: [`test_metrics_bridge.py`](swarm/monitoring/test_metrics_bridge.py). Запуск из корневого каталога репозитория:

```bash
python -m unittest discover -s swarm/monitoring -p "test_*.py"
```

Проверены ручное горизонтальное масштабирование, распределение реплик между узлами, автоматическое восстановление контейнера и срабатывание оповещений о недоступности приложения и превышении порога количества аномалий.

### Нагрузочное тестирование

Испытания проведены 02.12.2026 с использованием Locust на Windows. Продолжительность каждого теста — 300 секунд, интенсивность — один запрос в секунду на виртуальное устройство.

| Показатель | 100 RPS | 500 RPS | 1100 RPS |
|---|---:|---:|---:|
| Успешные запросы | 29 900 | 149 000 | 324 500 |
| Ошибки | 0 | 0 | 0 |
| Средний RPS за 300 с | 99,67 | 496,67 | 1081,67 |
| Средняя задержка, мс | 71,86 | 90,78 | 127 |
| P95, мс | 84 | 130 | 220 |
| P99, мс | 120 | 350 | 390 |
| Обнаруженные аномалии | 300 | 1500 | 3300 |
| Precision / Recall | 100% | 100% | 100% |

Суммарно обработано 503 400 запросов без ошибок. Все 5100 искусственно сгенерированных аномалий обнаружены без ложных срабатываний и пропусков.

### Сравнение сред развертывания

| Среда | Целевой RPS | Успешные запросы | P99, мс |
|---|---:|---:|---:|
| Windows | 1100 | 328 465 | 26 |
| Kubernetes | 1100 | 329 446 | 35 |
| Docker Swarm | 1100 | 324 500 | 390 |

Во всех трех испытаниях Locust достигнута производительность более 1000 RPS без ошибок. При сравнении задержек необходимо учитывать различия вычислительных ресурсов, количество моделируемых устройств и передачу запросов через Интернет при тестировании AWS.
