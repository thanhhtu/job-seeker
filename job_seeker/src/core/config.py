from typing import Literal

from pydantic import AliasChoices, Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # Database
    database_url: str

    # LLM (see src/agent/llm/factory.py)
    llm_provider: Literal["auto", "mistral", "openrouter"] = "auto"
    llm_model: str = ""
    mistral_api_key: str = ""
    openrouter_api_key: str = Field(
        default="",
        validation_alias=AliasChoices("openrouter_key", "openrouter_api_key"),
    )
    openrouter_base_url: str = "https://openrouter.ai/api/v1"
    # Comma-separated; OpenRouter tries these in order when the main model fails
    # (rate-limited, down). Empty string disables fallback.
    llm_fallback_models: str = "nvidia/nemotron-3.5-super-vl:free,z-ai/glm-5.3:free"

    # Embedding (Ollama)
    ollama_base_url: str

    # BGE Reranker (Docker service at port 8001)
    reranker_url: str = "http://localhost:8001"
    reranker_top_k: int = 10
    reranker_desc_max_chars: int = 500
    reranker_timeout: int = 90

    # LangSmith tracing
    langsmith_tracing: bool = False
    langsmith_api_key: str = ""
    langsmith_project: str = "job-seeker"

    # Auth (JWT)
    jwt_secret: str = "somethingsecret"
    jwt_algorithm: str = "HS256"
    jwt_expire_minutes: int = 30
    jwt_refresh_expire_days: int = 7

    @field_validator("jwt_secret", mode="after")
    @classmethod
    def jwt_secret_non_empty(cls, v: str) -> str:
        s = (v or "").strip()
        if not s:
            return "dev-only-change-me-use-a-long-random-secret"
        return s


settings = Settings()

