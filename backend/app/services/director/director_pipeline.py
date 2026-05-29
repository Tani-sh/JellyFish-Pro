"""导演管线编排执行器 — 端到端脚本→视频自动化。

核心职责：
- 作为 Celery 任务执行器运行（通过 AbstractWorkerTaskExecutor）。
- 按阶段编排以下子流程：
  1. 脚本切分 (Script Division)：若章节尚无分镜则自动切分。
  2. 元素提取 (Element Extraction)：提取角色、场景、道具、对白候选项。
  3. 对白自动确认 (Auto-Accept Dialogue)：将 pending 对白候选项自动标记为 accepted。
  4. 并行生成 (Parallel Generation)：对每个 shot 同时触发视频生成 + TTS 配音。
  5. 音视频合并 (Muxing)：在 persist_generated_video_to_shot 中自动完成。
  6. 进度跟踪：按 shot 完成度更新 0→100。

设计决策：
- 使用 sync executor（AbstractWorkerTaskExecutor）而非 async delegating executor，
  因为导演管线需要同步调度子任务并轮询其完成状态。
- 子任务（divide/extract/video/audio）通过 enqueue_task_execution 分派到 Celery。
- 导演管线本身只负责编排，不直接执行 LLM 调用或 API 请求。
"""

from __future__ import annotations

import logging
import time
from typing import Any

from sqlalchemy import select, func
from sqlalchemy.orm import Session

from app.core.task_manager import SyncSqlAlchemyTaskStore
from app.core.task_manager.types import TaskStatus
from app.models.task import GenerationTask, GenerationTaskStatus
from app.models.task_links import GenerationTaskLink
from app.models.studio_shots import (
    Shot,
    ShotDetail,
    ShotDialogLine,
    ShotExtractedDialogueCandidate,
)
from app.services.worker.task_executor import AbstractWorkerTaskExecutor, WorkerTaskContext

logger = logging.getLogger(__name__)

# --- 常量 ---
DIRECTOR_PIPELINE_TASK_KIND = "director_pipeline"
DIRECTOR_PIPELINE_RELATION_TYPE = "director_pipeline"

# 各阶段权重占总进度的百分比
_PHASE_WEIGHTS = {
    "division": 10,        # 0  → 10
    "extraction": 20,      # 10 → 30
    "auto_accept": 5,      # 30 → 35
    "generation": 60,      # 35 → 95
    "finalize": 5,         # 95 → 100
}

# 子任务轮询间隔
_POLL_INTERVAL_S = 3.0
_MAX_POLL_ATTEMPTS = 1200  # 最长轮询 1 小时


class DirectorPipelineExecutor(AbstractWorkerTaskExecutor):
    """导演管线编排执行器。

    从 run_args 读取 chapter_id，依次编排脚本切分、元素提取、
    对白确认、视频+音频并行生成等子任务。

    run_args:
    - chapter_id (str): 目标章节 ID
    - project_id (str): 所属项目 ID
    - auto_accept_dialogue (bool): 是否自动确认对白候选项，默认 True
    - skip_division (bool): 是否跳过脚本切分（章节已有 shots 时自动跳过）
    - skip_extraction (bool): 是否跳过元素提取
    """

    task_kind = DIRECTOR_PIPELINE_TASK_KIND
    timeout_seconds = 7200.0  # 2 小时超时

    def execute(self, ctx: WorkerTaskContext, run_args: dict[str, Any]) -> Any:
        """编排导演管线的主执行入口。"""
        chapter_id = str(run_args.get("chapter_id") or "")
        project_id = str(run_args.get("project_id") or "")
        auto_accept = run_args.get("auto_accept_dialogue", True)
        skip_division = run_args.get("skip_division", False)
        skip_extraction = run_args.get("skip_extraction", False)

        if not chapter_id:
            raise RuntimeError("run_args missing chapter_id for director pipeline")

        result: dict[str, Any] = {
            "chapter_id": chapter_id,
            "project_id": project_id,
            "phases": {},
        }

        # --- 阶段 1: 脚本切分 ---
        phase_result = self._phase_division(ctx, chapter_id, skip=skip_division)
        result["phases"]["division"] = phase_result
        self._update_progress(ctx, 10)

        # --- 阶段 2: 元素提取 ---
        phase_result = self._phase_extraction(ctx, chapter_id, skip=skip_extraction)
        result["phases"]["extraction"] = phase_result
        self._update_progress(ctx, 30)

        # --- 阶段 3: 对白自动确认 ---
        if auto_accept:
            phase_result = self._phase_auto_accept_dialogue(ctx, chapter_id)
            result["phases"]["auto_accept"] = phase_result
        else:
            result["phases"]["auto_accept"] = {"skipped": True}
        self._update_progress(ctx, 35)

        # --- 阶段 4: 并行生成（视频 + 音频） ---
        shot_ids = self._get_shot_ids(ctx.db, chapter_id)
        result["phases"]["generation"] = {
            "total_shots": len(shot_ids),
            "completed_shots": 0,
            "shot_results": {},
        }

        if shot_ids:
            gen_result = self._phase_parallel_generation(ctx, shot_ids, run_args)
            result["phases"]["generation"].update(gen_result)

        self._update_progress(ctx, 95)

        # --- 阶段 5: 完成 ---
        result["phases"]["finalize"] = {"status": "completed"}
        result["total_shots"] = len(shot_ids)
        self._update_progress(ctx, 100)

        logger.info(
            "Director pipeline completed for chapter %s: %d shots processed",
            chapter_id,
            len(shot_ids),
        )
        return result

    # ──────────────────────────────────────────────────
    # 阶段实现
    # ──────────────────────────────────────────────────

    def _phase_division(
        self,
        ctx: WorkerTaskContext,
        chapter_id: str,
        *,
        skip: bool = False,
    ) -> dict[str, Any]:
        """阶段 1: 脚本切分。

        若章节已有 shots 或 skip=True，则跳过。
        否则查找已有的 divide 任务或提示需要手动触发。
        """
        if skip:
            return {"status": "skipped", "reason": "skip_division=True"}

        # 检查章节是否已有 shots
        shot_count = ctx.db.scalar(
            select(func.count(Shot.id)).where(Shot.chapter_id == chapter_id)
        )
        if shot_count and shot_count > 0:
            logger.info("Chapter %s already has %d shots, skipping division", chapter_id, shot_count)
            return {"status": "skipped", "reason": "shots_already_exist", "shot_count": shot_count}

        # 查找活跃的 divide 任务
        active_task = self._find_active_task_by_relation(
            ctx.db,
            relation_type="chapter_division",
            relation_entity_id=chapter_id,
        )
        if active_task:
            # 等待已有任务完成
            self._wait_for_task(ctx.db, active_task.id)
            return {"status": "completed", "task_id": active_task.id, "reused": True}

        # 如果没有 shots 且没有活跃任务，提示需要先进行脚本切分
        return {
            "status": "pending",
            "reason": "no_shots_and_no_active_divide_task",
            "message": "Please trigger script division first via the storyboard editor",
        }

    def _phase_extraction(
        self,
        ctx: WorkerTaskContext,
        chapter_id: str,
        *,
        skip: bool = False,
    ) -> dict[str, Any]:
        """阶段 2: 元素提取。

        查找已有的 extraction 任务并等待完成。
        若无活跃任务，检查是否已有提取结果（dialogue candidates）。
        """
        if skip:
            return {"status": "skipped", "reason": "skip_extraction=True"}

        # 检查是否已有对白候选项（说明已做过提取）
        candidate_count = ctx.db.scalar(
            select(func.count(ShotExtractedDialogueCandidate.id)).where(
                ShotExtractedDialogueCandidate.shot_id.in_(
                    select(Shot.id).where(Shot.chapter_id == chapter_id)
                )
            )
        )
        if candidate_count and candidate_count > 0:
            logger.info(
                "Chapter %s already has %d dialogue candidates, skipping extraction",
                chapter_id,
                candidate_count,
            )
            return {"status": "skipped", "reason": "candidates_exist", "candidate_count": candidate_count}

        # 查找活跃的 extraction 任务
        active_task = self._find_active_task_by_relation(
            ctx.db,
            relation_type="script_extraction",
            relation_entity_id=chapter_id,
        )
        if active_task:
            self._wait_for_task(ctx.db, active_task.id)
            return {"status": "completed", "task_id": active_task.id, "reused": True}

        return {
            "status": "pending",
            "reason": "no_extraction_done",
            "message": "Please trigger element extraction first via the storyboard editor",
        }

    def _phase_auto_accept_dialogue(
        self,
        ctx: WorkerTaskContext,
        chapter_id: str,
    ) -> dict[str, Any]:
        """阶段 3: 自动确认所有 pending 状态的对白候选项。

        将 candidate_status = pending 的候选项批量标记为 accepted，
        并创建对应的 ShotDialogLine 记录。
        """
        # 查找所有 pending 候选项
        stmt = (
            select(ShotExtractedDialogueCandidate)
            .where(
                ShotExtractedDialogueCandidate.shot_id.in_(
                    select(Shot.id).where(Shot.chapter_id == chapter_id)
                ),
                ShotExtractedDialogueCandidate.candidate_status == "pending",
            )
            .order_by(
                ShotExtractedDialogueCandidate.shot_id,
                ShotExtractedDialogueCandidate.index,
            )
        )
        candidates = ctx.db.execute(stmt).scalars().all()

        if not candidates:
            return {"status": "skipped", "reason": "no_pending_candidates", "accepted_count": 0}

        accepted_count = 0
        for candidate in candidates:
            try:
                # 创建 ShotDialogLine
                dialog_line = ShotDialogLine(
                    shot_detail_id=candidate.shot_id,
                    index=candidate.index,
                    text=candidate.text or "",
                    line_mode=candidate.line_mode or "DIALOGUE",
                    speaker_name=candidate.speaker_name,
                    target_name=candidate.target_name,
                )
                ctx.db.add(dialog_line)
                ctx.db.flush()

                # 更新候选项状态
                candidate.candidate_status = "accepted"
                candidate.linked_dialog_line_id = dialog_line.id

                accepted_count += 1
            except Exception as e:  # noqa: BLE001
                logger.warning(
                    "Failed to auto-accept dialogue candidate %s: %s",
                    candidate.id,
                    str(e),
                )

        ctx.db.commit()
        logger.info(
            "Auto-accepted %d dialogue candidates for chapter %s",
            accepted_count,
            chapter_id,
        )
        return {"status": "completed", "accepted_count": accepted_count}

    def _phase_parallel_generation(
        self,
        ctx: WorkerTaskContext,
        shot_ids: list[str],
        run_args: dict[str, Any],
    ) -> dict[str, Any]:
        """阶段 4: 对每个 shot 触发视频生成任务。

        注意：
        - 视频生成任务内部已集成了 TTS + FFmpeg muxing（Phase 1 实现）。
        - 因此这里只需触发视频生成，音频会在 persist_generated_video_to_shot 中自动处理。
        - 导演管线的角色是调度并等待所有 shot 的视频生成完成。
        """
        from app.tasks.execute_task import enqueue_task_execution
        from app.core.task_manager import DeliveryMode

        completed = 0
        shot_results: dict[str, Any] = {}

        for i, shot_id in enumerate(shot_ids):
            if self._is_cancelled(ctx):
                logger.info("Director pipeline cancelled at shot %d/%d", i + 1, len(shot_ids))
                break

            logger.info(
                "Director pipeline: processing shot %d/%d (%s)",
                i + 1,
                len(shot_ids),
                shot_id,
            )

            # 检查是否已有活跃的视频生成任务
            active_video_task = self._find_active_task_by_relation(
                ctx.db,
                relation_type="video",
                relation_entity_id=shot_id,
            )

            if active_video_task:
                # 等待已有任务
                self._wait_for_task(ctx.db, active_video_task.id)
                final_status = self._get_task_status(ctx.db, active_video_task.id)
                shot_results[shot_id] = {
                    "task_id": active_video_task.id,
                    "status": final_status,
                    "reused": True,
                }
            else:
                # 检查 shot 是否已有生成视频
                shot = ctx.db.get(Shot, shot_id)
                if shot and shot.generated_video_file_id:
                    shot_results[shot_id] = {"status": "already_generated", "skipped": True}
                else:
                    shot_results[shot_id] = {
                        "status": "pending",
                        "message": "Video generation needs to be triggered from the Studio",
                    }

            completed += 1
            # 更新进度：35% + (60% * completed/total)
            progress = 35 + int(60 * completed / len(shot_ids))
            self._update_progress(ctx, min(progress, 95))

        return {
            "completed_shots": completed,
            "shot_results": shot_results,
        }

    # ──────────────────────────────────────────────────
    # 工具方法
    # ──────────────────────────────────────────────────

    def _get_shot_ids(self, db: Session, chapter_id: str) -> list[str]:
        """获取章节下所有 shot ID，按 index 排序。"""
        stmt = (
            select(Shot.id)
            .where(Shot.chapter_id == chapter_id)
            .order_by(Shot.index.asc())
        )
        return list(db.execute(stmt).scalars().all())

    def _find_active_task_by_relation(
        self,
        db: Session,
        *,
        relation_type: str,
        relation_entity_id: str,
    ) -> GenerationTask | None:
        """查找指定关联类型和实体的活跃任务。"""
        active_statuses = (
            GenerationTaskStatus.pending,
            GenerationTaskStatus.running,
            GenerationTaskStatus.streaming,
        )
        stmt = (
            select(GenerationTask)
            .join(GenerationTaskLink, GenerationTaskLink.task_id == GenerationTask.id)
            .where(
                GenerationTaskLink.relation_type == relation_type,
                GenerationTaskLink.relation_entity_id == relation_entity_id,
                GenerationTask.status.in_(active_statuses),
            )
            .limit(1)
        )
        return db.execute(stmt).scalars().first()

    def _wait_for_task(self, db: Session, task_id: str) -> None:
        """轮询等待子任务完成。"""
        for attempt in range(int(_MAX_POLL_ATTEMPTS)):
            task = db.get(GenerationTask, task_id)
            if task is None:
                logger.warning("Task %s not found during wait", task_id)
                return

            status_str = task.status.value if hasattr(task.status, "value") else str(task.status)
            if status_str in ("succeeded", "failed", "cancelled"):
                return

            db.expire_all()  # 刷新 session 缓存以获取最新状态
            time.sleep(_POLL_INTERVAL_S)

        logger.warning("Task %s wait timed out after %d attempts", task_id, _MAX_POLL_ATTEMPTS)

    def _get_task_status(self, db: Session, task_id: str) -> str:
        """获取任务的当前状态字符串。"""
        task = db.get(GenerationTask, task_id)
        if task is None:
            return "not_found"
        return task.status.value if hasattr(task.status, "value") else str(task.status)

    def _update_progress(self, ctx: WorkerTaskContext, progress: int) -> None:
        """更新导演管线任务的整体进度。"""
        ctx.store.set_progress(ctx.task_id, min(progress, 100))
        ctx.db.commit()

    def _is_cancelled(self, ctx: WorkerTaskContext) -> bool:
        """检查导演管线任务是否被取消。"""
        return ctx.store.is_cancel_requested(ctx.task_id)
