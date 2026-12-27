"""Application configuration loaded from CAIRN_* environment variables."""

from typing import Any, Literal

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime settings for Cairn services and CLI commands."""

    model_config = SettingsConfigDict(
        env_prefix="CAIRN_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    database_url: str = "postgresql://cairn:cairn@127.0.0.1:5439/cairn"
    nats_url: str = "nats://127.0.0.1:4229"
    llm_provider: Literal["offline", "gemini", "openai", "anthropic"] = "offline"
    embed_provider: Literal["offline", "openai", "gemini"] = "offline"
    embed_dim: int = 256
    api_token: str | None = None
    otlp_endpoint: str | None = None
    api_host: str = "0.0.0.0"
    api_port: int = 8000
    relay_probe_port: int = 8081
    worker_probe_port: int = 8082
    gemini_api_key: str | None = None
    openai_api_key: str | None = None
    openai_base_url: str = "https://api.openai.com/v1"
    anthropic_api_key: str | None = None
    llm_model: str | None = None
    embed_model: str | None = None

    @field_validator("api_port", mode="before")
    @classmethod
    def _ignore_k8s_service_link_port(cls, value: Any) -> Any:
        """Ignore Kubernetes auto-injected CAIRN_API_PORT=tcp://<ip>:<port> service links."""
        if isinstance(value, str) and value.startswith(("tcp://", "udp://")):
            return 8000
        return value
