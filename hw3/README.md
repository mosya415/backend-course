# ДЗ 3. Предсказание по идентификатору объявления

Нужны Python 3.12+, Docker и Docker Compose. Все команды ниже выполняются из папки `hw3`.

## Установка

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

Для сборки зависимости `psycopg2`, которую устанавливает `yandex-pgmigrate`, нужны заголовки PostgreSQL и компилятор. В Debian/Ubuntu их можно установить командой `sudo apt-get install libpq-dev gcc python3-dev`. В macOS — `brew install libpq`, затем добавить каталог `$(brew --prefix libpq)/bin` в `PATH`. Пакет `psycopg2-binary` также указан в зависимостях согласно условию.

## База данных и миграция

При первом запуске с новым томом сгенерируйте пароль. Сохраните его локально и задавайте тот же `PGPASSWORD` в следующих сессиях, пока используется этот том. Миграция и сервис читают пароль из окружения.

```bash
export PGPASSWORD="$(openssl rand -hex 16)"
docker compose up -d --wait
pgmigrate -d db -t latest migrate
```

Конфигурация миграций находится в `db/migrations.yml`, SQL — в `db/migrations/V001__create_users_and_items.sql`. Повторный запуск `pgmigrate` учитывает таблицу версий и пропускает применённую миграцию.

В таблице `users` находятся `id`, `first_name`, `last_name`, `is_verified` и `violations_qty`. Таблица `items` содержит `id`, `seller_id`, `name`, `description`, `category` и `images_qty`. Связь один-ко-многим задаётся внешним ключом `items.seller_id → users.id`. Идентификаторы генерирует PostgreSQL. Счётчики изображений и нарушений не могут быть отрицательными.

## Запуск и запросы

```bash
fastapi dev
```

По умолчанию сервис использует `postgresql://postgres@localhost:5435/hw`. Для другого подключения задайте переменную `DATABASE_URL`. Пул соединений открывается на время работы приложения, соединение выдаётся на запрос и возвращается в пул после обработки.

`POST /simple_predict?item_id=1` принимает один обязательный query-параметр `item_id` — положительное целое число в диапазоне PostgreSQL INTEGER. Пример:

```bash
curl -X POST 'http://127.0.0.1:8000/simple_predict?item_id=1'
```

Объявление и признак подтверждения продавца читаются одним параметризованным SQL-запросом с `JOIN`. Затем вызывается тот же метод предсказания, который используется в `POST /predict`.

Ответ с HTTP 200 содержит JSON boolean. Значение `true` означает нарушение — продавец не подтверждён и изображений нет. В остальных случаях возвращается `false`. Ошибки входного параметра дают HTTP 400, отсутствие объявления — HTTP 404, ошибки БД или метода предсказания — HTTP 500.

Операции создания пользователей и объявлений доступны через `UserRepository.create` и `ListingRepository.create`. Создать пример данных можно из этой папки:

```bash
python - <<'PY'
import asyncio
import asyncpg
from database import DEFAULT_DATABASE_URL
from repositories.listings import ListingRepository
from repositories.users import UserRepository

async def main():
    connection = await asyncpg.connect(DEFAULT_DATABASE_URL)
    try:
        async with connection.transaction():
            user = await UserRepository(connection).create("Иван", "Петров")
            item = await ListingRepository(connection).create(
                user.id, "Стол", "Деревянный стол", 2, 0
            )
        print(item.id)
    finally:
        await connection.close()

asyncio.run(main())
PY
```

## Проверка

Запустите PostgreSQL и экспортируйте `PGPASSWORD` в терминале с тестами.

```bash
python -m pytest -v
```

Для тестов можно задать отдельную БД через `TEST_DATABASE_URL`. Пользователь тестовой БД должен иметь право создавать схемы. По умолчанию используется та же локальная БД `hw`.

Фикстура создаёт отдельную схему со случайным именем и дважды запускает в ней настоящую миграцию. Каждый тест работает в своей транзакции с последующим откатом. После сессии тестовая схема удаляется.

Проверяются HTTP-ответы обеих ручек, валидация, отсутствие объявления, ошибки БД и предсказания, создание и чтение записей, внешний ключ, ограничения счётчиков и получение актуального состояния продавца.

Только тесты без БД:

```bash
python -m pytest -v -m "not integration"
```
