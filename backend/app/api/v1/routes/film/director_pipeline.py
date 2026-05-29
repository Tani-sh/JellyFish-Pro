"""导演管线 API 路由。

职责：
- 提供导演管线任务的创建、启动接口。
- 遵循与 generated_video.py 相同的路由模式。
- API 层负责收参、鉴权、响应组织（不含业务逻辑）。
"""

from __future__ import annotations

from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.dependencies import get_db
from app.schemas.common import ApiResponse, created_response, success_response
from app.services.director.director_tasks import (
    DirectorTaskCreateResult,
    create_director_pipeline_task,
    find_active_director_task,
    spawn_director_pipeline_task,
)
from .common import TaskCreated


router = APIRouter()


class DirectorPipelineRequest(BaseModel):
    """导演管线启动请求体。"""

    chapter_id: str = Field(..., description="目标章节 ID")
    project_id: str = Field(..., description="所属项目 ID")
    auto_accept_dialogue: bool = Field(True, description="是否自动确认对白候选项")
    skip_division: bool = Field(False, description="是否跳过脚本切分（章节已有 shots 时自动跳过）")
    skip_extraction: bool = Field(False, description="是否跳过元素提取")


class DirectorPipelineCreated(BaseModel):
    """导演管线任务创建结果。"""

    task_id: str = Field(..., description="任务 ID")
    reused: bool = Field(False, description="是否复用了已有的活跃任务")
    chapter_id: str = Field(..., description="关联章节 ID")


@router.post(
    "/tasks/director-pipeline",
    response_model=ApiResponse[DirectorPipelineCreated],
    status_code=201,
    summary="启动导演管线（脚本→视频一键生成）",
)
async def create_director_pipeline(
    body: DirectorPipelineRequest,
    db: AsyncSession = Depends(get_db),
) -> ApiResponse[DirectorPipelineCreated]:
    """创建并启动导演管线任务。

    导演管线会自动编排以下流程：
    1. 脚本切分（若章节无 shots）
    2. 元素提取（角色、场景、道具、对白）
    3. 对白自动确认
    4. 逐镜头视频生成 + TTS 配音 + 音视频合并

    幂等性：若章节已有活跃的导演管线任务，直接返回已有任务 ID。
    """
    result: DirectorTaskCreateResult = await create_director_pipeline_task(
        db,
        chapter_id=body.chapter_id,
        project_id=body.project_id,
        auto_accept_dialogue=body.auto_accept_dialogue,
        skip_division=body.skip_division,
        skip_extraction=body.skip_extraction,
    )

    await db.commit()

    if not result.reused:
        spawn_director_pipeline_task(result.task_id)

    return created_response(
        DirectorPipelineCreated(
            task_id=result.task_id,
            reused=result.reused,
            chapter_id=result.chapter_id,
        )
    )
