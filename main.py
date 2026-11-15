import logging

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from repository import ModerationRulesRepository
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
