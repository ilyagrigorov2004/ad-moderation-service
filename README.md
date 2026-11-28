# Ad Moderation Service

Домашние задания по курсу «Backend-разработка».

- ДЗ №1: API модерации объявлений.
- ДЗ №2: asyncio и потоки (папка `hw2`).
- ДЗ №3: PostgreSQL, миграции, репозитории и `/simple_predict`.

## Запуск ДЗ №3

Нужны Python 3.12+ и Docker с Docker Compose. Команды выполняются из корня репозитория в активном виртуальном окружении:

```bash
pip install -r requirements.txt
docker compose up -d --wait
pgmigrate -d db -t latest migrate
uvicorn main:app --reload
```

Swagger UI: http://127.0.0.1:8000/docs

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

Старый `POST /predict` продолжает принимать полные данные объявления. Результат модерации пока не записывается в БД, как и в ДЗ №1.

## Тесты

С запущенным PostgreSQL:

```bash
python -m pytest tests -v
```

Интеграционные тесты используют отдельную временную схему для каждого теста, создают данные через фикстуры и удаляют свою схему после теста. Рабочие таблицы не очищаются. При необходимости задайте `TEST_DATABASE_URL` для отдельной тестовой базы.

ДЗ №2 проверяется из каждой папки задания отдельно (см. `hw2/README.md`).
