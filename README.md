# TripGo Trip Service

Сервис поездок на Go и PostgreSQL. Принимает запросы по HTTP и gRPC, обрабатывает команды из Kafka. [HTTP-контракт](contracts/openapi/trip-service.openapi.yaml) · [gRPC-контракт](contracts/proto/trip/v1/trip_service.proto).

## Запуск

Нужны Go 1.26+, Docker с Buildx, make, tripgoctl и rpk. Для `make generate` нужен `protoc`, для `make lint` нужен golangci-lint v2.

```sh
tripgoctl cluster start
tripgoctl environment start
tripgoctl connect
make prepare-broker
make migrate
make run
```

tripgoctl создаёт `.env` с адресами окружения. Настройки перечислены в [.env.example](.env.example), Makefile загружает их из `.env`. Адреса Jaeger, Grafana и Redpanda Console выводит `tripgoctl connect`.

Docker: `make docker-build`, затем `make docker-run`. Образ на distroless, около 42 МБ, запуск не от root. Для доступа к локальной БД используется `--network host` (Linux).

## Проверки

```sh
make generate
make test
make test-integration
make lint
```

`make test` запускает тесты с `-race` и выводит покрытие. Для `make test-integration` нужны `DATABASE_URL` или `INTEGRATION_DATABASE_URL`, права `CREATE SCHEMA` и `BROKER_BROKERS`. Тесты создают отдельные схемы, Kafka-топики и группу, затем удаляют их.

## Архитектура

HTTP и gRPC вызывают одни и те же сценарии. Usecase зависит от домена и интерфейсов репозиториев. Обработчики и сценарии разбиты по действиям, зависимости собираются в `internal/container`.

Между слоями передаётся доменная Trip, поэтому отдельного model/ нет. Ответы и ошибки преобразуются в HTTP-слое. Сгенерированный код оставлен в api/, как в первой работе, чтобы не менять существующие импорты.

## Решения

- Read Committed: гонки создания закрывает частичный уникальный индекс по активному водителю, завершения - условие status = 'active' в UPDATE. Более строгая изоляция для этих операций не нужна.
- Менеджер транзакций передаёт транзакцию через context. При ошибке или панике делает rollback, при успехе - commit. Rollback ограничен DATABASE_QUERY_TIMEOUT и выполняется даже после отмены запроса.
- Idempotency-Key хранится 24 часа. Ключ, поездка и история создаются в одной транзакции; очистка протухших ключей запускается раз в час.

## Опрос устаревших поездок

`сканер → приоритетная очередь → воркеры → Push Service`

Сканер читает активные поездки порциями, начиная с тех, по которым дольше всего не было координат. Если точек ещё нет, отсчёт идёт от начала поездки. Очередь держит этот порядок между тиками. В полной очереди новая задача вытесняет самую свежую, если поездка молчит дольше. Иначе отбрасывается сама новая задача. После первого дропа сканер ждёт следующего тика.

Сохранённая координата снимает задачу из очереди и исключает поездку из порции, которую сканер читает в этот момент. Push Service вызывается с таймаутом. Для одной поездки между попытками проходит хотя бы `POSITION_CHECK_INTERVAL`.

| Переменная | По умолчанию | Что задаёт |
|---|---|---|
| `POSITION_CHECK_INTERVAL` | `30s` | Период опроса |
| `POSITION_STALE_AFTER` | `60s` | Через сколько поездка считается устаревшей |
| `POSITION_QUEUE_SIZE` | `100` | Вместимость очереди |
| `POSITION_WORKERS` | `4` | Число воркеров |
| `POSITION_SCAN_BATCH_SIZE` | `100` | Размер порции из БД |
| `PUSH_GRPC_ADDR` | Из `.env` | gRPC-адрес заглушки |
| `PUSH_REQUEST_TIMEOUT` | `1s` | Таймаут запроса к заглушке |

В `tripgoctl environment logs push-service` видны команды `REQUEST_POSITION`. Под нагрузкой смотрите на `tripgo.stale_checks` с `result=dropped`, глубину очереди и число занятых воркеров.

## gRPC

`TripService` слушает `GRPC_ADDR` (по умолчанию `:9091`). Доступны `CreateTrip`, `GetTrip`, `FinishTrip`, `AddPosition`, `ListPositions` и `WatchTripPositions`. Последний отдаёт новые координаты. Если буфер подписчика переполнен или не успел опустеть после завершения поездки, сервер завершает подписку с кодом `RESOURCE_EXHAUSTED`. При остановке сервиса сервер даёт остальным RPC время завершиться.

В gRPC-запросах указывайте цену и обе координаты явно, даже если они равны нулю. Новые координаты с датой раньше `0001-01-01T00:00:00Z` отклоняются. Для старых записей HTTP и gRPC возвращают эту минимальную дату.

`ListPositions` возвращает до 100 точек по умолчанию и до 1000 по явному `limit`. Для следующей страницы передайте `next_after_position_id` из ответа в `after_position_id`, сохранив те же включительные границы `from` и `to`. Нулевой курсор в ответе означает конец списка.

```sh
grpcurl -plaintext localhost:9091 list
grpcurl -plaintext -d '{"service":"tripgo.trip.v1.TripService"}' localhost:9091 grpc.health.v1.Health/Check
```

| Ошибка | gRPC | HTTP |
|---|---|---|
| Валидация | `INVALID_ARGUMENT` | 400 |
| Поездка не найдена | `NOT_FOUND` | 404 |
| Поездка завершена | `FAILED_PRECONDITION` | 409 |
| Водитель занят | `ALREADY_EXISTS` | 409 |
| Внутренняя ошибка | `INTERNAL` | 500 |

Push Service вызывается только по gRPC. Соединение одно на весь сервис, общий бюджет всех попыток задаёт `PUSH_REQUEST_TIMEOUT`.

## Kafka

| Топик | Ключ | Заголовки |
|---|---|---|
| `trip.events.v1` | `trip_id` | `event_type` (`trip.completed`), `event_id`, `content-type: application/json` |
| `trip.commands.v1` | `driver_id` | `content-type: application/json` |
| `trip.commands.v1.dlq` | Ключ исходной команды | Исходные заголовки, `dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`, `dlq.original_offset`, `dlq.occurred_at` |

Формат JSON и примеры есть в [контрактах событий](contracts/events/README.md). Группа `trip-service` обрабатывает партиции независимо, внутри каждой сохраняет порядок. Запись в `processed_commands` и создание поездки входят в одну транзакцию. Оффсет коммитится после транзакции, распознанного дубля или подтверждённой записи в DLQ. При сбое DLQ оффсет этой партиции остаётся прежним. Для проверки через Console отправьте валидную команду, её копию и битый JSON с заголовком `content-type: application/json`.

`make prepare-broker` задаёт лимит уже созданного DLQ. При входном лимите 1 МиБ значение по умолчанию даёт запас 4 КиБ под заголовки. При другом входном лимите задайте `BROKER_DLQ_MAX_BATCH_BYTES` в `.env` перед настройкой брокера и запуском сервиса. Для команды нужны права на изменение настроек DLQ.

Если Kafka вернула постоянную ошибку записи в DLQ, consumer приостанавливает только проблемную партицию. После устранения причины перезапустите сервис. Чтение продолжится с сохранённого оффсета.

После коммита завершения поездки событие попадает в очередь в памяти (`EVENT_QUEUE_SIZE`, по умолчанию 64). HTTP и gRPC отвечают сразу. Событие может потеряться при переполнении очереди, падении сервиса, истечении времени на остановку или отказе брокера. Ошибки видны в логе и `tripgo.events.published` с `result=error`. Если подтверждение Kafka потерялось, результат доставки неизвестен.

Для сквозной проверки в Jaeger завершите поездку по gRPC, затем возьмите `traceparent` из опубликованного события. Отправьте через Console валидную команду с этим заголовком. По её `trace_id` будут видны gRPC-вызов, `publish`, `consume` и запрос создания поездки в PostgreSQL.

## Устойчивость

Push и Kafka повторяют запросы при таймаутах и временных ошибках. Для gRPC это `UNAVAILABLE`, `DEADLINE_EXCEEDED`, `INTERNAL` и `RESOURCE_EXHAUSTED`. В последнем случае сервер может задать паузу через `retry-after`. При отмене запроса или ошибке валидации повторов нет.

По умолчанию всего 3 попытки (`PUSH_RETRY_MAX_ATTEMPTS`). Первая пауза 100 мс (`PUSH_BACKOFF_INITIAL`), дальше она удваивается (`PUSH_BACKOFF_MULTIPLIER=2`). Разброс составляет 20% (`PUSH_BACKOFF_JITTER=0.2`), предел паузы 2 с (`PUSH_BACKOFF_MAX`).

| Вызов | Одна попытка | Общий бюджет |
|---|---|---|
| Push | `PUSH_ATTEMPT_TIMEOUT=500ms` | `PUSH_REQUEST_TIMEOUT=1s` |
| Kafka | `BROKER_ATTEMPT_TIMEOUT=1s` | `BROKER_TIMEOUT=3s` |

При повторе сохраняется ID запроса или события. Если Kafka записала событие, но подтверждение потерялось, возможен дубль.

У всех воркеров общий token bucket на 40 токенов (`PUSH_RATE_LIMIT_BURST`). За секунду добавляется 20 токенов (`PUSH_RATE_LIMIT_RPS`). Каждая попытка Push расходует один токен. Если токены закончились, воркер сразу берёт следующую задачу, чтобы очередь не росла из-за ожидания.

После 5 последовательных сбоев (`PUSH_BREAKER_FAILURES`) circuit breaker блокирует вызовы Push и прерывает ожидание повторов. Через 5 с (`PUSH_BREAKER_COOLDOWN`) он пропускает по одной пробе. Две успешные пробы (`PUSH_BREAKER_SUCCESSES`) возвращают сервис в обычный режим. При новом сбое пауза начинается заново.

Метрики повторов и лимитера: `tripgo.retry.attempts` и `tripgo.ratelimit.decisions`. Текущее состояние брейкера показывает `tripgo.circuitbreaker.state`, число переходов в каждое состояние считает `tripgo.circuitbreaker.transitions`.

## Кеш поездок (вариант B)

HTTP и gRPC читают поездки из общего кеша в памяти процесса. При одновременных промахах по одному ID в PostgreSQL уходит один запрос. После создания поездки через API или Kafka, сохранения координат и завершения поездки сервис удаляет запись из кеша.

Лимит `CACHE_MAX_ENTRIES=10000` делится между шардами (`CACHE_SHARDS=16`). У каждого свой мьютекс и LRU. Запись живёт `CACHE_TTL=30s`. Фоновая очистка удаляет просроченные записи. При заполнении шарда они удаляются раньше актуальных.

Из 100 GET одной поездки 99 попали в кеш. После завершения следующий GET вернул `completed`. Попадания и промахи видны в `tripgo.cache.requests`, размер кеша в `tripgo.cache.size`. Вытеснения по TTL и размеру считает `tripgo.cache.evictions`, явные сбросы записей считает `tripgo.cache.invalidations`.
