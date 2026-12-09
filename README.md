# Ad Moderation Service

Домашние задания по курсу «Backend-разработка».

- ДЗ №1: API модерации объявлений.
- ДЗ №2: asyncio и потоки (папка `hw2`).
- ДЗ №3: PostgreSQL, миграции, репозитории и `/simple_predict`.
- ДЗ №4: фоновая модерация через PostgreSQL Outbox и Kafka.

## Запуск ДЗ №4

Нужны Python 3.12+ и Docker с Docker Compose. Откройте корень репозитория. Для сборки зависимости `psycopg2`, которую устанавливает `yandex-pgmigrate`, нужен `pg_config` из пакета разработки PostgreSQL (например, `libpq-dev` в Debian/Ubuntu).

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
docker compose up -d --wait
./docker/redpanda/create_topics.sh
pgmigrate -d db -t latest migrate
```

В трёх отдельных терминалах с активированным `venv` запустите по одному процессу.

| Процесс | Команда |
| --- | --- |
| API | `python -m uvicorn main:app` |
| Relay | `python -m jobs.outbox_relay` |
| Воркер | `python -m jobs.moderation_worker` |

Swagger UI доступен на http://127.0.0.1:8000/docs, Redpanda Console на
http://localhost:8080. По умолчанию relay и воркер подключаются к брокеру
на `localhost:9092`. Адрес можно изменить через `KAFKA_BOOTSTRAP_SERVERS`.
Скрипт подготовки создаёт три партиции в `moderation.requests` и одну в
`moderation.requests.dlq`.

База по умолчанию: `hw`, порт `5435`, пользователь и пароль `postgres` (только локальная разработка). Для приложения адрес можно переопределить переменной окружения `DATABASE_URL`; для pgmigrate используется `db/migrations.yml`.

## Схема БД

`users.id` — первичный ключ пользователя.
`ads.id` — первичный ключ объявления.
`ads.seller_id` — внешний ключ на `users.id` (один пользователь может иметь несколько объявлений).
Количество нарушений и изображений не может быть отрицательным.

## Пример проверки

Подключиться к базе:

```bash
docker compose exec postgres psql -U postgres -d hw
```

Добавить тестового пользователя и объявление одним SQL-запросом:

```sql
WITH new_user AS (
    INSERT INTO users (first_name, last_name, is_verified)
    VALUES ('Ivan', 'Ivanov', FALSE)
    RETURNING id
)
INSERT INTO ads (seller_id, name, description, category, images_qty)
SELECT id, 'Book', 'Used book', 1, 0 FROM new_user
RETURNING id;
```

В Swagger вызовите `POST /simple_predict` с query-параметром `item_id`, равным ID из результата INSERT.

Пример ответа для неподтверждённого продавца без изображений:

```json
{"is_violation": true}
```

- 200 — результат предсказания.
- 400 — неверный или отсутствующий идентификатор.
- 404 — объявление не найдено.

`POST /predict` по-прежнему принимает полные данные объявления.

Для фоновой модерации отправьте `POST /async_predict` с JSON
`{"item_id": 1}` (подставьте ID объявления). API вернёт HTTP 202 и
`{"task_id": 1, "status": "pending"}` после записи задачи и события outbox
в одной транзакции PostgreSQL. `GET /moderation_result/{task_id}` возвращает
статус `pending`, `completed` или `failed` вместе с полями `is_violation`
и `error_message`. Для неизвестного ID возвращается 404, для невалидного
ID — 400.

Relay помечает запись как отправленную после подтверждения от Kafka.
При сбое между подтверждением и фиксацией транзакции возможна повторная
отправка. Воркер использует ID события для дедупликации, повторяет временные
ошибки до трёх попыток и отправляет необработанные сообщения в DLQ. Offset
подтверждается после обработки сообщения или записи в DLQ и сохранения
статуса задачи. При сбое в этом промежутке возможны дубли в DLQ.

## Аудит и мониторинг

После успешных ответов `/predict` и `/simple_predict` FastAPI добавляет строку
в `logs/predictions.jsonl` через `BackgroundTasks`. Если процесс завершится
сразу после ответа, аудит-запись может потеряться. Задачи модерации вместе
с событиями outbox фиксируются в PostgreSQL до ответа, поэтому их обработку
можно продолжить после перезапуска.

Разовый запуск монитора из корня проекта:

```bash
python -m jobs.moderation_monitor
```

Монитор дописывает метрики в `logs/moderation_monitor.log`. Для запуска
каждые пять минут подставьте абсолютный путь к проекту и его виртуальному
окружению в `jobs/crontab.example` и добавьте строку в `crontab -e`.
Если PostgreSQL использует другой адрес, задайте `DATABASE_URL` также
для процесса cron.

## Тесты

С запущенным PostgreSQL:

```bash
python -m pytest tests -v
```

Kafka для тестов не требуется. Интеграционные тесты используют отдельную временную схему для каждого теста, применяют в ней миграции, создают данные через фикстуры и удаляют схему после теста. Рабочие таблицы не очищаются. При необходимости задайте `TEST_DATABASE_URL` для отдельной тестовой базы.

ДЗ №2 проверяется из каждой папки задания отдельно (см. `hw2/README.md`).
