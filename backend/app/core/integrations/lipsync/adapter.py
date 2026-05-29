"""SyncLabs 唇形同步 API 适配器。

职责：
- 将视频 + 音频提交到 SyncLabs API 进行唇形同步处理。
- 轮询任务状态直到完成或超时。
- 返回唇形同步后的视频二进制数据。

说明：
- SyncLabs (https://synclabs.so) 是一个云端唇形同步服务。
- 替代方案：Wav2Lip、SadTalker（本地 GPU），HeyGen（云端）。
- 当 SyncLabs 不可用时，可通过修改此适配器切换到其他供应商。
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any, Optional

logger = logging.getLogger(__name__)


class SyncLabsLipSyncAdapter:
    """SyncLabs 云端唇形同步适配器。

    流程：
    1. POST /lipsync — 提交视频 URL + 音频 URL
    2. GET /lipsync/{id} — 轮询任务状态
    3. 任务完成后返回同步视频的下载 URL

    参数说明：
    - api_key: SyncLabs API 密钥
    - base_url: API 基础地址，默认 https://api.synclabs.so
    """

    DEFAULT_BASE_URL = "https://api.synclabs.so"
    POLL_INTERVAL_S = 5.0
    MAX_POLL_ATTEMPTS = 360  # 30 分钟最大等待

    async def sync(
        self,
        *,
        api_key: str,
        video_url: str,
        audio_url: str,
        model: Optional[str] = None,
        base_url: Optional[str] = None,
        timeout_s: float = 1800.0,
    ) -> dict[str, Any]:
        """提交唇形同步任务并等待完成。

        参数：
        - api_key: SyncLabs API 密钥
        - video_url: 待同步视频的可下载 URL
        - audio_url: 对白音频的可下载 URL
        - model: 唇形同步模型（可选，默认由 SyncLabs 决定）
        - base_url: API 基础地址覆盖
        - timeout_s: 总超时秒数

        返回：
        - dict 包含 "output_url" 字段（同步后视频的下载 URL）
        """
        try:
            import httpx
        except ImportError as e:  # pragma: no cover
            raise RuntimeError("httpx is required for lip-sync tasks") from e

        url_base = (base_url or self.DEFAULT_BASE_URL).rstrip("/")
        headers = {
            "x-api-key": api_key,
            "Content-Type": "application/json",
        }

        # --- 1. 提交唇形同步任务 ---
        body: dict[str, Any] = {
            "videoUrl": video_url,
            "audioUrl": audio_url,
        }
        if model:
            body["model"] = model

        async with httpx.AsyncClient(timeout=timeout_s) as client:
            create_resp = await client.post(
                f"{url_base}/lipsync",
                headers=headers,
                json=body,
            )
            create_resp.raise_for_status()
            create_data = create_resp.json()
            task_id = create_data.get("id")
            if not task_id:
                raise RuntimeError(f"SyncLabs returned no task ID: {create_data}")

            logger.info("SyncLabs lip-sync task created: %s", task_id)

            # --- 2. 轮询任务状态 ---
            for attempt in range(self.MAX_POLL_ATTEMPTS):
                await asyncio.sleep(self.POLL_INTERVAL_S)

                poll_resp = await client.get(
                    f"{url_base}/lipsync/{task_id}",
                    headers=headers,
                )
                poll_resp.raise_for_status()
                poll_data = poll_resp.json()
                status = poll_data.get("status", "").lower()

                if status == "completed":
                    output_url = poll_data.get("outputUrl") or poll_data.get("output_url")
                    if not output_url:
                        raise RuntimeError(f"SyncLabs completed but no output URL: {poll_data}")
                    logger.info("SyncLabs lip-sync completed: %s → %s", task_id, output_url)
                    return {"output_url": output_url, "task_id": task_id, "status": "completed"}

                if status in ("failed", "error"):
                    error_msg = poll_data.get("error") or poll_data.get("message") or "Unknown error"
                    raise RuntimeError(f"SyncLabs lip-sync failed: {error_msg}")

                logger.debug(
                    "SyncLabs lip-sync polling attempt %d/%d, status=%s",
                    attempt + 1,
                    self.MAX_POLL_ATTEMPTS,
                    status,
                )

            raise TimeoutError(f"SyncLabs lip-sync timed out after {self.MAX_POLL_ATTEMPTS} attempts")

    async def download_result(
        self,
        *,
        output_url: str,
        timeout_s: float = 120.0,
    ) -> bytes:
        """下载唇形同步后的视频文件二进制数据。

        参数：
        - output_url: SyncLabs 返回的已同步视频下载 URL
        - timeout_s: 下载超时秒数

        返回：
        - 视频文件的 bytes 内容
        """
        try:
            import httpx
        except ImportError as e:  # pragma: no cover
            raise RuntimeError("httpx is required for lip-sync tasks") from e

        async with httpx.AsyncClient(timeout=timeout_s) as client:
            resp = await client.get(output_url)
            resp.raise_for_status()
            return resp.content
