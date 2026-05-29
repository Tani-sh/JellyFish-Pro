"""音频/TTS生成共享输入输出契约。"""

from __future__ import annotations

from typing import Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.core.contracts.provider import ProviderKey

AudioResponseFormat = Literal["mp3", "opus", "aac", "flac", "wav", "pcm"]


class AudioGenerationInput(BaseModel):
    """音频/TTS生成输入：支持文本、声音人设、模型、语速等。"""

    model_config = ConfigDict(extra="forbid")

    text: str = Field(..., description="需要合成为语音的文本内容")
    model: Optional[str] = Field("tts-1", description="音频/TTS模型名称（可选，如 tts-1, tts-1-hd）")
    voice: Optional[str] = Field("alloy", description="说话人/音色名称（如 alloy, echo, onyx, nova）")
    speed: Optional[float] = Field(1.0, description="语速控制，范围通常在 0.25 到 4.0 之间")
    response_format: Optional[AudioResponseFormat] = Field("wav", description="音频响应格式")

    @model_validator(mode="after")
    def validate_text(self) -> "AudioGenerationInput":
        if not (self.text or "").strip():
            raise ValueError("text must not be empty")
        return self


class AudioGenerationResult(BaseModel):
    """音频/TTS生成结果：返回音频 URL/文件内容以及 file_id。"""

    model_config = ConfigDict(extra="forbid")

    url: Optional[str] = Field(None, description="生成音频的可下载/访问 URL")
    file_id: Optional[str] = Field(None, description="落库后的 FileItem.id（type=audio）")
    provider: Optional[ProviderKey] = Field(None, description="供应商标识")

    @model_validator(mode="after")
    def require_url_or_file_id(self) -> "AudioGenerationResult":
        if not self.url and not self.file_id:
            raise ValueError("Either url or file_id must be set")
        return self
