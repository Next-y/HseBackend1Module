# Модерация объявлений

Подготовка из корня проекта

```sh
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip install --no-deps -r db/requirements.txt
docker compose up -d --wait
sh docker/redpanda/create_topics.sh
pgmigrate -d db -t latest migrate
```

В трёх терминалах активируй окружение (`source .venv/bin/activate`) и запусти по одной команде.

```sh
fastapi dev
python -m jobs.outbox_relay
python -m jobs.moderation_worker
```

Объявление закрывается через `POST /close?item_id=1`.

```sh
pytest -m "not integration"
pytest -m integration
```

Для интеграционных тестов нужны PostgreSQL и Redis. В `jobs/crontab.example` замени `/opt/backend` на путь к проекту.

Если API перезапустится сразу после ответа, запись аудита может потеряться, потому что BackgroundTasks работает в том же процессе. Задачу модерации и событие в outbox сохраняем в одной транзакции PostgreSQL, поэтому после перезапуска обработка продолжится.
