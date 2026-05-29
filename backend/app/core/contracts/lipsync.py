"""唇形同步/口型对齐共享输入输出契约。"""

from __future__ import annotations

from typing import Optional

from pydantic import BaseModel, ConfigDict, Field, model_validator

from app.core.contracts.provider import ProviderKey


class LipSyncInput(BaseModel):
    """唇形同步输入：包括待同步的视频文件/URL 与音频文件/URL。"""

    model_config = ConfigDict(extra="forbid")

    video_file_id: Optional[str] = Field(None, description="待对口型的视频 FileItem.id")
    video_url: Optional[str] = Field(None, description="待对口型的视频可下载 URL（若没有 file_id）")
    audio_file_id: Optional[str] = Field(None, description="声音/对白音频 FileItem.id")
    audio_url: Optional[str] = Field(None, description="声音/对白音频可下载 URL（若没有 file_id）")

    model: Optional[str] = Field(None, description="唇形同步/口型对齐模型（可选）")

    @model_validator(mode="after")
    def validate_inputs(self) -> "LipSyncInput":
        if not self.video_file_id and not self.video_url:
            raise ValueError("video_file_id or video_url must be provided")
        if not self.audio_file_id and not self.audio_url:
            raise ValueError("audio_file_id or audio_url must be provided")
        return self


class LipSyncResult(BaseModel):
    """唇形同步结果：返回合并唇形同步后的视频文件 URL 和/或 file_id。"""

    model_config = ConfigDict(extra="forbid")

    url: Optional[str] = Field(None, description="生成唇形同步视频的下载 URL")
    file_id: Optional[str] = Field(None, description="落库后的 FileItem.id（type=video）")
    provider: Optional[ProviderKey] = Field(None, description="供应商标识")

    @model_validator(mode="after")
    def require_url_or_file_id(self) -> "LipSyncResult":
        if not self.url and not self.file_id:
            raise ValueError("Either url or file_id must be set")
        return self
