from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field


class PredictRequest(BaseModel):
    model_config = ConfigDict(
        strict=True,
        extra="forbid",
        str_strip_whitespace=True,
    )

    seller_id: int = Field(gt=0)
    is_verified_seller: bool
    item_id: int = Field(gt=0)
    name: str = Field(min_length=1)
    description: str = Field(min_length=1)
    category: int = Field(ge=0)
    images_qty: int = Field(ge=0)


Id = Annotated[int, Field(gt=0, le=2_147_483_647)]


class AsyncPredictRequest(BaseModel):
    model_config = ConfigDict(strict=True, extra="forbid")

    item_id: Id


class PendingTask(BaseModel):
    task_id: int
    status: Literal["pending"] = "pending"


class ModerationEvent(BaseModel):
    event_id: UUID
    task_id: Id
    item_id: Id
    created_at: datetime


class ModerationResult(BaseModel):
    task_id: int
    status: Literal["pending", "completed", "failed"]
    is_violation: bool | None
    error_message: str | None
