Сервис модерации объявлений на FastAPI. `POST /simple_predict?item_id=1` возвращает `true`, если есть нарушение.

```sh
python -m pip install -r requirements.txt
python -m pip install --no-deps -r db/requirements.txt
docker compose up -d --wait
pgmigrate -d db -t latest migrate
fastapi dev
```

Тесты с запущенной БД: `python -m pytest -q`.
