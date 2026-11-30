import logging
from typing import Annotated

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from repository import ItemsRepository, ModerationRulesRepository, get_connection
from schemas import PredictRequest
from service import ModerationService


logger = logging.getLogger(__name__)

app = FastAPI(title="Модерация объявлений")
moderation_service = ModerationService(ModerationRulesRepository())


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
async def predict(payload: PredictRequest) -> bool:
    return moderation_service.predict(payload)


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
async def simple_predict(
    item_id: Annotated[int, Query(gt=0, le=2_147_483_647)],
) -> bool:
    async with get_connection() as connection:
        payload = await ItemsRepository(connection).get_for_prediction(item_id)
    if payload is None:
        raise HTTPException(status_code=404, detail="Объявление не найдено")
    return moderation_service.predict(payload)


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
