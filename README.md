# AIIP content

Документы, вложения и PDF-экспорт. `content` обслуживает HTTP и события;
`content-pdf` запускается отдельным Deployment из того же образа с
`CONTENT_ROLE=pdf`. Данные лежат в Postgres, объекты — в SeaweedFS S3.

## Запуск

Рядом с `content` нужен `../aiip-kit`. `make build` передаёт библиотеку
в Docker через BuildKit.

Нужны Python 3.14, `uv`, Postgres, RabbitMQ, Dragonfly, SeaweedFS, а также
доступ к `auth` и `projects`. Конфиг — `config.toml`: `make config` собирает
его из `config.toml.example` и выдачи `make -C infra service name=content`;
впиши `auth.client_secret` из `make client name=content` в auth. Для хоста
`make run` и `make migrate` сами переопределяют адреса кластера на localhost,
config.toml не трогают:

```bash
uv sync
make upgrade
make run
```

`make check` запускает формат, lint и mypy; `make test` — unit-тесты.
Миграция `0001_content` создаёт все таблицы, включая общие inbox/outbox.
Откат начальной миграции запрещён, поскольку уничтожил бы документы и файлы.

## Контракты

- [HTTP API](docs/endpoints.md) — маршруты и схемы.
- [Устройство](docs/design.md) и [статус требований](docs/requirements.md).
- `content.events`, `content.live`, `content.commands` — конверт `MessageV1`;
  запись событий вместе с данными через outbox из `aiip-kit`.
- Очереди `content.projects-events` и `content.pdf-render` из
  `backend/messaging.md`; консьюмеры используют inbox из `aiip-kit`.
- Права читаются через `DragonflyAccessChecker` из `aiip-kit`. Проверка
  пользовательского JWT — `aud=aiip`.

## Выкатка в k3d

Нужны Docker, k3d, kubectl и запущенная инфраструктура AIIP с Traefik и KEDA
(`make -C ../infra up`). Контекст по умолчанию — `k3d-aiip`, namespace — `apps`.
При первом запуске выполните `make config` и получите служебный секрет через
`make -C ../auth client name=content`. Для экспорта отчётов также нужен
работающий `incidents`.

Секрет `content` создаётся из `config.toml` с адресами, доступными
**из кластера** (`postgres.infra:5432`, `rabbitmq.infra:5672` — vhost `aiip`,
`dragonfly.infra:6379`, `s3.endpoint_url = http://seaweedfs.infra:8333`).
Единственное исключение — KEDA не умеет читать TOML, поэтому `make secret`
кладёт в секрет и `RABBITMQ_URL` отдельным ключом для TriggerAuthentication.
`AUTH_URL`, `PROJECTS_URL`, `INCIDENTS_URL` можно опустить — возьмутся
встроенные адреса сервисов. Если нужен OTLP, используйте
`http://alloy.infra:4318`.

```bash
make up
```

`make up` создаёт Secret `content` из `config.toml` с адресами, доступными
из кластера (в гит не попадает), собирает и импортирует образ с уникальным тегом,
ждёт завершения Job `content-migrate` и выкатывает HTTP Deployment
и `content-pdf` с тем же образом. При сбое миграции выкатка не начинается.
При сбое rollout команда пытается вернуть предыдущие версии Deployment;
Secret и схема БД при этом не откатываются.

Для пошагового запуска выполните `make build IMAGE=...`,
`make secret`, `make migrate-job IMAGE=...`, `make deploy IMAGE=...`
в этом порядке. Передавайте один и тот же новый тег на всех трёх шагах с `IMAGE`.
Не запускайте две выкатки этого сервиса одновременно: Job миграций общий.
Для проверки Job и Deployment используйте `kubectl --context k3d-aiip -n apps
logs job/content-migrate` (пока Job ещё существует) и
`kubectl --context k3d-aiip -n apps get deploy content content-pdf`.

KEDA держит 0–1 реплику `content-pdf` по длине очереди `content.pdf-render`;
обработка идёт с `prefetch=1` и пулом Postgres в одно соединение.
При нуле реплик успешный rollout подтверждает обновление Deployment, а
работу воркера можно проверить запуском PDF-экспорта.

Локальный маршрут `http://s3.localhost` выключен. Шаблон в
`infra/seaweedfs/content-s3.yaml.example` рассчитан на браузер с `http://localhost`.
До включения проверьте на изолированном стенде отказ SeaweedFS без действительной
подписи, CORS и отсутствие подписанных URL в логах. Только после проверки
задайте `S3__PUBLIC_ENDPOINT=http://s3.localhost` в `env` контейнера `content`
HTTP Deployment. `s3.endpoint_url` оставьте внутренним. Используйте URL целиком
без замены хоста и пути, без cookies; при PUT передайте выданный `Content-Type`.

## Известные внешние зависимости

Проект должен выдать `document.write` (PRJ-4), а `auth` — служебные токены
(AUTH-4). Для экспорта отчёта `incidents` предоставляет
`GET /internal/v1/investigations/{id}/report` со служебным токеном
`aud=incidents` и правом `incidents.reports.read`. Ответ содержит `report` и `incident`;
`content-pdf` использует данные отчёта и заголовок инцидента. Экспорт
документа не требует этого endpoint.

## Версия сервиса

Версия сервиса берётся из `[project].version` в `pyproject.toml` при запуске.
Тег релиза — `v` и эта версия. Версия маршрутов `/api/v1` от неё не зависит.
