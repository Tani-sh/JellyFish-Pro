"""导演管线任务创建与调度服务。

职责：
- 提供 API 层调用入口来创建和启动导演管线任务。
- 遵循与 script_processing_tasks.py 相同的模式：
  create_X_task() → 创建任务记录 + GenerationTaskLink
  spawn_X_task() → enqueue_task_execution() 分派到 Celery
- 保证幂等性：若已有活跃的导演管线任务，返回已有任务 ID。
"""

from __future__ import annotations

import logging
from dataclasses import dataclass

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.task_manager import DeliveryMode, SqlAlchemyTaskStore, TaskManager
from app.core.task_manager.types import TaskStatus
from app.models.task import GenerationTask, GenerationTaskStatus
from app.models.task_links import GenerationTaskLink
from app.services.director.director_pipeline import (
    DIRECTOR_PIPELINE_RELATION_TYPE,
    DIRECTOR_PIPELINE_TASK_KIND,
)

logger = logging.getLogger(__name__)

_ACTIVE_TASK_STATUSES = (
    GenerationTaskStatus.pending,
    GenerationTaskStatus.running,
    GenerationTaskStatus.streaming,
)


class _CreateOnlyTask:
    """仅用于 TaskManager.create，占位符任务类。"""

    async def run(self, *args: object, **kwargs: object):
        return None

    async def status(self) -> dict[str, object]:
        return {}

    async def is_done(self) -> bool:
        return False

    async def get_result(self) -> object:
        return None


@dataclass(slots=True)
class DirectorTaskCreateResult:
    """导演管线任务创建结果。"""
    task_id: str
    status: TaskStatus
    reused: bool
    chapter_id: str


async def find_active_director_task(
    db: AsyncSession,
    *,
    chapter_id: str,
) -> GenerationTask | None:
    """查找指定章节的活跃导演管线任务。

    参数：
    - chapter_id: 目标章节 ID

    返回：
    - 活跃的 GenerationTask 或 None
    """
    stmt = (
        select(GenerationTask)
        .join(GenerationTaskLink, GenerationTaskLink.task_id == GenerationTask.id)
        .where(
            GenerationTaskLink.relation_type == DIRECTOR_PIPELINE_RELATION_TYPE,
            GenerationTaskLink.relation_entity_id == chapter_id,
            GenerationTask.status.in_(_ACTIVE_TASK_STATUSES),
        )
        .limit(1)
    )
    return (await db.execute(stmt)).scalars().first()


async def create_director_pipeline_task(
    db: AsyncSession,
    *,
    chapter_id: str,
    project_id: str,
    auto_accept_dialogue: bool = True,
    skip_division: bool = False,
    skip_extraction: bool = False,
) -> DirectorTaskCreateResult:
    """创建导演管线任务记录。

    参数：
    - chapter_id: 目标章节 ID
    - project_id: 所属项目 ID
    - auto_accept_dialogue: 是否自动确认对白候选项
    - skip_division: 是否跳过脚本切分
    - skip_extraction: 是否跳过元素提取

    返回：
    - DirectorTaskCreateResult（包含 task_id, status, reused, chapter_id）
    """
    # 幂等性：若已有活跃任务则返回
    existing = await find_active_director_task(db, chapter_id=chapter_id)
    if existing is not None:
        status_value = existing.status.value if hasattr(existing.status, "value") else str(existing.status)
        return DirectorTaskCreateResult(
            task_id=existing.id,
            status=TaskStatus(status_value),
            reused=True,
            chapter_id=chapter_id,
        )

    # 创建新任务
    store = SqlAlchemyTaskStore(db)
    tm = TaskManager(store=store, strategies={})
    run_args = {
        "chapter_id": chapter_id,
        "project_id": project_id,
        "auto_accept_dialogue": auto_accept_dialogue,
        "skip_division": skip_division,
        "skip_extraction": skip_extraction,
    }
    task_record = await tm.create(
        task=_CreateOnlyTask(),
        mode=DeliveryMode.async_polling,
        task_kind=DIRECTOR_PIPELINE_TASK_KIND,
        run_args=run_args,
    )

    # 写入关联链接
    db.add(
        GenerationTaskLink(
            task_id=task_record.id,
            resource_type="task_link",
            relation_type=DIRECTOR_PIPELINE_RELATION_TYPE,
            relation_entity_id=chapter_id,
        )
    )
    await db.flush()

    logger.info(
        "Director pipeline task created: %s for chapter %s",
        task_record.id,
        chapter_id,
    )

    return DirectorTaskCreateResult(
        task_id=task_record.id,
        status=task_record.status,
        reused=False,
        chapter_id=chapter_id,
    )


def spawn_director_pipeline_task(task_id: str) -> None:
    """启动导演管线任务到 Celery 后台执行。

    参数：
    - task_id: 已创建的任务 ID
    """
    from app.tasks.execute_task import enqueue_task_execution

    enqueue_task_execution(task_id)
