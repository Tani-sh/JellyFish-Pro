"""OpenAI Audio/TTS API Adapter: 合成语音。"""

from __future__ import annotations

from typing import Any

from app.core.contracts.audio_generation import AudioGenerationInput, AudioGenerationResult
from app.core.contracts.provider import ProviderConfig


class OpenAIAudioApiAdapter:
    """OpenAI 语音合成 (TTS)：POST /audio/speech。"""

    async def synthesize(
        self,
        *,
        cfg: ProviderConfig,
        inp: AudioGenerationInput,
        timeout_s: float,
    ) -> bytes:
        """调用 OpenAI /audio/speech 获取音频文件的二进制数据。"""
        try:
            import httpx
        except ImportError as e:  # pragma: no cover
            raise RuntimeError("httpx is required for audio generation tasks") from e

        base_url = (cfg.base_url or "https://api.openai.com/v1").rstrip("/")
        headers = {
            "Authorization": f"Bearer {cfg.api_key}",
            "Content-Type": "application/json",
        }
        body: dict[str, Any] = {
            "input": inp.text,
            "voice": inp.voice or "alloy",
            "model": inp.model or "tts-1",
        }
        if inp.response_format:
            body["response_format"] = inp.response_format
        if inp.speed is not None:
            body["speed"] = inp.speed

        async with httpx.AsyncClient(timeout=timeout_s) as client:
            r = await client.post(f"{base_url}/audio/speech", headers=headers, json=body)
            r.raise_for_status()
            return r.content
