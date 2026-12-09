from typing import Literal

from pydantic import BaseModel, Field

MAX_DB_ID = 2_147_483_647


class AsyncPredictRequest(BaseModel):
    item_id: int = Field(gt=0, le=MAX_DB_ID, strict=True)


class AsyncPredictResponse(BaseModel):
    task_id: int
    status: Literal["pending"] = "pending"


class ModerationResultResponse(BaseModel):
    task_id: int
    status: Literal["pending", "completed", "failed"]
    is_violation: bool | None
    error_message: str | None
