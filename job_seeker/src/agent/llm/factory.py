"""Chat model factory shared by the agent nodes.

Provider selection (``LLM_PROVIDER``):
- ``openrouter``: OpenAI-compatible API at ``OPENROUTER_BASE_URL``
- ``mistral``: Mistral cloud API
- ``auto`` (default): ``openrouter`` when an OpenRouter key is set, else ``mistral``

``LLM_MODEL`` overrides the per-provider default model.
"""

from __future__ import annotations

from langchain_core.language_models.chat_models import BaseChatModel

from src.core.config import settings
from src.core.logger import get_logger

logger = get_logger(__name__)

DEFAULT_MODELS = {
    "mistral": "mistral-large-latest",
    "openrouter": "google/gemma-4-31b-it:free",
}


def resolve_provider() -> str:
    provider = settings.llm_provider
    if provider == "auto":
        return "openrouter" if settings.openrouter_api_key else "mistral"
    return provider


def resolve_model(provider: str) -> str:
    return settings.llm_model.strip() or DEFAULT_MODELS[provider]


def resolve_fallback_models(model: str) -> list[str]:
    names = [m.strip() for m in settings.llm_fallback_models.split(",")]
    return [m for m in dict.fromkeys(names) if m and m != model]


def build_chat_model(*, temperature: float) -> BaseChatModel:
    provider = resolve_provider()
    model = resolve_model(provider)

    if provider == "openrouter":
        if not settings.openrouter_api_key:
            raise RuntimeError("LLM_PROVIDER=openrouter but OPENROUTER_KEY is not set")
        from langchain_openai import ChatOpenAI

        fallbacks = resolve_fallback_models(model)
        llm: BaseChatModel = ChatOpenAI(
            model=model,
            api_key=settings.openrouter_api_key,
            base_url=settings.openrouter_base_url,
            temperature=temperature,
            # OpenRouter model routing: try the next model if one is rate-limited or down
            extra_body={"models": [model, *fallbacks]} if fallbacks else None,
        )
        if fallbacks:
            logger.info("LLM fallbacks: %s", fallbacks)
    else:
        if not settings.mistral_api_key:
            raise RuntimeError("No LLM key set: add OPENROUTER_KEY or MISTRAL_API_KEY")
        from langchain_mistralai import ChatMistralAI

        llm = ChatMistralAI(
            model=model,
            api_key=settings.mistral_api_key,
            temperature=temperature,
        )

    logger.info("LLM initialised: provider=%s model=%s temperature=%s", provider, model, temperature)
    return llm
