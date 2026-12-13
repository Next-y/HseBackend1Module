import logging

from fastapi import BackgroundTasks, FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from audit import log_prediction
from repository import ItemsRepository, ModerationRepository, get_connection
from schemas import AsyncPredictRequest, Id, ModerationResult, PendingTask, PredictRequest
from service import moderation_service


logger = logging.getLogger(__name__)

app = FastAPI(title="Модерация объявлений")


@app.get("/")
async def root() -> dict[str, str]:
    return {"message": "Hello World"}


@app.post(
    "/predict",
    response_model=bool,
    response_description="true — есть нарушения, false — нарушений нет",
    responses={
        400: {"description": "Некорректные данные"},
        500: {"description": "Внутренняя ошибка"},
        "4XX": {"description": "Ошибка запроса"},
    },
)
async def predict(payload: PredictRequest, background_tasks: BackgroundTasks) -> bool:
    result = moderation_service.predict(payload)
    background_tasks.add_task(log_prediction, payload.item_id, result, "/predict")
    return result


@app.post(
    "/simple_predict",
    response_model=bool,
    response_description="true — есть нарушения, false — нарушений нет",
    responses={
        400: {"description": "Некорректный item_id"},
        404: {"description": "Объявление не найдено"},
        500: {"description": "Внутренняя ошибка"},
        "4XX": {"description": "Ошибка запроса"},
    },
)
async def simple_predict(item_id: Id, background_tasks: BackgroundTasks) -> bool:
    async with get_connection() as connection:
        payload = await ItemsRepository(connection).get_for_prediction(item_id)
    if payload is None:
        raise HTTPException(status_code=404, detail="Объявление не найдено")
    result = moderation_service.predict(payload)
    background_tasks.add_task(log_prediction, item_id, result, "/simple_predict")
    return result


@app.post("/async_predict", responses={
    400: {"description": "Некорректный item_id"},
    404: {"description": "Объявление не найдено"},
    "4XX": {"description": "Ошибка запроса"},
})
async def async_predict(payload: AsyncPredictRequest) -> PendingTask:
    async with get_connection() as connection:
        task_id = await ModerationRepository(connection).create(payload.item_id)
    if task_id is None:
        raise HTTPException(status_code=404, detail="Объявление не найдено")
    return PendingTask(task_id=task_id)


@app.get("/moderation_result/{task_id}", responses={
    400: {"description": "Некорректный task_id"},
    404: {"description": "Задача не найдена"},
    "4XX": {"description": "Ошибка запроса"},
})
async def moderation_result(task_id: Id) -> ModerationResult:
    async with get_connection() as connection:
        result = await ModerationRepository(connection).get(task_id)
    if result is None:
        raise HTTPException(status_code=404, detail="Задача не найдена")
    return result


@app.exception_handler(RequestValidationError)
async def validation_error_handler(
    request: Request, exc: RequestValidationError
) -> JSONResponse:
    errors = [
        {"loc": error["loc"], "msg": error["msg"], "type": error["type"]}
        for error in exc.errors()
    ]
    return JSONResponse(
        status_code=400,
        content={"detail": errors},
    )


@app.exception_handler(Exception)
async def internal_error_handler(request: Request, exc: Exception) -> JSONResponse:
    logger.error("Ошибка при обработке %s", request.url.path, exc_info=exc)
    return JSONResponse(
        status_code=500,
        content={"detail": "Internal server error"},
    )
