"""独立 TTS 音频生成任务运行器。

职责：
- 作为 Celery 任务执行器运行，接受 task_id 和 run_args。
- 从 shot 的已确认对白 (ShotDialogLine) 中提取文本。
- 通过角色 voice_id 选择合适的配音声线。
- 调用 OpenAI TTS API 合成语音。
- 将音频文件上传到 RustFS 并关联到 shot。

设计决策：
- 遵循 run_video_generation_task 的相同模式（async runner + TaskStore）。
- 音频文件以 FileItem 形式存储，usage_kind = generated_audio。
- 每个 shot 的对白按 index 排序后拼接为完整文本。
"""

from __future__ import annotations

import base64
import logging

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core import storage
from app.core.db import async_session_maker
from app.core.task_manager import SqlAlchemyTaskStore
from app.core.task_manager.types import TaskStatus
from app.core.contracts.audio_generation import AudioGenerationInput, AudioGenerationResult
from app.core.contracts.provider import ProviderConfig
from app.core.integrations.openai.audio import OpenAIAudioApiAdapter
from app.models.studio import FileItem, Shot, ShotDetail
from app.models.studio_shots import ShotDialogLine, ShotCharacterLink
from app.models.studio_assets import Character
from app.models.task_links import GenerationTaskLink
from app.services.worker.async_task_support import cancel_if_requested_async
from app.services.worker.task_logging import log_task_event, log_task_failure
from app.utils.files import create_file_from_url_or_b64

logger = logging.getLogger(__name__)


async def _resolve_voice_for_shot(session: AsyncSession, shot_id: str) -> str:
    """解析 shot 内主要说话角色的 voice_id，默认返回 "alloy"。

    查找策略：
    1. 从 ShotDialogLine 的 speaker_character_id 查找 Character.voice_id
    2. 从 ShotCharacterLink 查找第一个角色的 voice_id
    3. 兜底返回 "alloy"
    """
    # 策略 1: 从对白行的说话角色获取
    dialog_stmt = (
        select(ShotDialogLine.speaker_character_id)
        .where(
            ShotDialogLine.shot_detail_id == shot_id,
            ShotDialogLine.speaker_character_id.is_not(None),
        )
        .order_by(ShotDialogLine.index.asc())
        .limit(1)
    )
    result = await session.execute(dialog_stmt)
    speaker_char_id = result.scalar_one_or_none()

    if speaker_char_id:
        char = await session.get(Character, speaker_char_id)
        if char and char.voice_id:
            return char.voice_id

    # 策略 2: 从镜头角色关联获取
    link_stmt = (
        select(ShotCharacterLink.character_id)
        .where(ShotCharacterLink.shot_id == shot_id)
        .order_by(ShotCharacterLink.index.asc())
        .limit(1)
    )
    link_result = await session.execute(link_stmt)
    link_char_id = link_result.scalar_one_or_none()

    if link_char_id:
        char = await session.get(Character, link_char_id)
        if char and char.voice_id:
            return char.voice_id

    return "alloy"


async def _collect_dialogue_text(session: AsyncSession, shot_id: str) -> str:
    """收集 shot 的全部已确认对白文本，按 index 排序后拼接。

    返回：
    - 拼接后的对白文本字符串（可能为空）
    """
    stmt = (
        select(ShotDialogLine)
        .where(ShotDialogLine.shot_detail_id == shot_id)
        .order_by(ShotDialogLine.index.asc())
    )
    rows = (await session.execute(stmt)).scalars().all()
    return " ".join(line.text.strip() for line in rows if line.text and line.text.strip())


async def run_audio_generation_task(
    task_id: str,
    run_args: dict,
) -> None:
    """TTS 音频生成任务的 async runner。

    run_args 需要包含：
    - shot_id: 目标镜头 ID
    - provider: 供应商标识（openai）
    - api_key: API 密钥
    - base_url: API 基础地址（可选）
    - voice: 覆盖声线（可选，不设则从角色获取）
    - model: TTS 模型（可选，默认 tts-1）
    """
    async with async_session_maker() as session:
        try:
            store = SqlAlchemyTaskStore(session)
            await store.set_status(task_id, TaskStatus.running)
            await store.set_progress(task_id, 10)
            await session.commit()
            log_task_event("audio_generation", task_id, "running")

            if await cancel_if_requested_async(store=store, task_id=task_id, session=session):
                log_task_event("audio_generation", task_id, "cancelled", stage="before_execute")
                return

            shot_id = str(run_args.get("shot_id") or "")
            provider = str(run_args.get("provider") or "openai")
            api_key = str(run_args.get("api_key") or "")
            base_url = run_args.get("base_url")
            override_voice = run_args.get("voice")
            model = run_args.get("model") or "tts-1"

            if not shot_id:
                raise RuntimeError("run_args missing shot_id for audio generation")

            # 收集对白文本
            dialogue_text = await _collect_dialogue_text(session, shot_id)
            if not dialogue_text:
                logger.info("Shot %s has no dialogue, skipping TTS generation", shot_id)
                await store.set_result(task_id, {"skipped": True, "reason": "no_dialogue"})
                await store.set_progress(task_id, 100)
                await store.set_status(task_id, TaskStatus.succeeded)
                await session.commit()
                log_task_event("audio_generation", task_id, "succeeded", note="no_dialogue")
                return

            await store.set_progress(task_id, 30)
            await session.commit()

            # 解析声线
            voice_id = override_voice or await _resolve_voice_for_shot(session, shot_id)

            # 合成音频
            tts_adapter = OpenAIAudioApiAdapter()
            audio_input = AudioGenerationInput(
                text=dialogue_text,
                model=model,
                voice=voice_id,
                response_format="wav",
            )
            provider_cfg = ProviderConfig(
                provider=provider,  # type: ignore[arg-type]
                api_key=api_key,
                base_url=base_url,
            )

            if await cancel_if_requested_async(store=store, task_id=task_id, session=session):
                log_task_event("audio_generation", task_id, "cancelled", stage="before_tts")
                return

            audio_bytes = await tts_adapter.synthesize(
                cfg=provider_cfg,
                inp=audio_input,
                timeout_s=60.0,
            )

            await store.set_progress(task_id, 70)
            await session.commit()

            # 上传到 RustFS
            b64_str = base64.b64encode(audio_bytes).decode("ascii")
            b64_data_url = f"data:audio/wav;base64,{b64_str}"

            file_obj = await create_file_from_url_or_b64(
                session,
                b64_data=b64_data_url,
                name=f"shot-{shot_id}-audio",
                prefix=f"generated-audio/shots/{shot_id}",
                usage=None,
            )

            # 更新任务关联
            link_stmt = (
                select(GenerationTaskLink)
                .where(
                    GenerationTaskLink.task_id == task_id,
                    GenerationTaskLink.resource_type == "audio",
                    GenerationTaskLink.relation_type == "audio",
                    GenerationTaskLink.relation_entity_id == shot_id,
                )
                .limit(1)
            )
            link_row = (await session.execute(link_stmt)).scalars().first()
            if link_row is not None:
                link_row.file_id = file_obj.id

            # 完成任务
            result_payload = {
                "file_id": file_obj.id,
                "voice_id": voice_id,
                "model": model,
                "text_length": len(dialogue_text),
            }
            await store.set_result(task_id, result_payload)

            if await cancel_if_requested_async(store=store, task_id=task_id, session=session):
                log_task_event("audio_generation", task_id, "cancelled", stage="after_persist")
                return

            await store.set_progress(task_id, 100)
            await store.set_status(task_id, TaskStatus.succeeded)
            await session.commit()
            log_task_event("audio_generation", task_id, "succeeded")

        except Exception as exc:  # noqa: BLE001
            await session.rollback()
            async with async_session_maker() as s2:
                store = SqlAlchemyTaskStore(s2)
                await store.set_error(task_id, str(exc))
                await store.set_status(task_id, TaskStatus.failed)
                await s2.commit()
            log_task_failure("audio_generation", task_id, str(exc))
