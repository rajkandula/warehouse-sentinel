"""Gemini access layer.

One choke point for every model call so that budget metering, retries,
structured-output enforcement and tracing are impossible to bypass.

Supports both credential paths the hackathon allows:
  * Gemini API  (GEMINI_API_KEY)
  * Vertex AI   (GOOGLE_GENAI_USE_VERTEXAI=true + GOOGLE_CLOUD_PROJECT)
"""
from __future__ import annotations

import json
import random
import time
from typing import TypeVar

from pydantic import BaseModel, ValidationError

from .budget import TokenBudget
from .config import Settings, settings as default_settings
from .telemetry import log, span

T = TypeVar("T", bound=BaseModel)

_RETRYABLE = ("429", "500", "502", "503", "504", "deadline", "unavailable", "overloaded", "resource_exhausted")


class LLMUnavailable(RuntimeError):
    """Raised when no Gemini credentials are configured."""


class GeminiClient:
    """Thin, retrying, budget-aware wrapper over google-genai."""

    def __init__(self, budget: TokenBudget, config: Settings | None = None) -> None:
        self.settings = config or default_settings
        self.budget = budget
        self._client = None

    # -- client construction ------------------------------------------------
    def _ensure_client(self):
        if self._client is not None:
            return self._client
        from google import genai

        s = self.settings
        if s.use_vertex and s.project:
            self._client = genai.Client(vertexai=True, project=s.project, location=s.location)
        elif s.gemini_api_key:
            self._client = genai.Client(api_key=s.gemini_api_key)
        else:
            raise LLMUnavailable(
                "No Gemini credentials. Set GEMINI_API_KEY, or set "
                "GOOGLE_GENAI_USE_VERTEXAI=true with GOOGLE_CLOUD_PROJECT."
            )
        return self._client

    @property
    def available(self) -> bool:
        return self.settings.has_llm

    # -- core call ----------------------------------------------------------
    def structured(
        self,
        *,
        prompt: str,
        schema: type[T],
        system: str = "",
        model: str | None = None,
        thinking: str = "low",
        temperature: float = 0.2,
        max_output_tokens: int = 8192,
        step: str = "llm",
    ) -> T:
        """Call Gemini and return a validated instance of `schema`.

        Structured output is enforced server-side via response_schema, so a
        malformed payload is a hard error rather than a parsing guess.
        """
        from google.genai import types

        client = self._ensure_client()
        mdl = model or self.settings.model
        self.budget.check()

        cfg = types.GenerateContentConfig(
            response_mime_type="application/json",
            response_schema=schema,
            temperature=temperature,
            max_output_tokens=max_output_tokens,
            system_instruction=system or None,
            thinking_config=types.ThinkingConfig(thinking_level=thinking),
            automatic_function_calling=types.AutomaticFunctionCallingConfig(disable=True),
        )

        last_exc: Exception | None = None
        for attempt in range(self.settings.max_attempts):
            with span("gemini.call", step=step, model=mdl, attempt=attempt) as sp:
                try:
                    resp = client.models.generate_content(model=mdl, contents=prompt, config=cfg)
                    tokens = _usage_tokens(resp)
                    self.budget.charge(tokens)
                    sp["tokens"] = tokens
                    sp["budget_used"] = self.budget.used

                    parsed = getattr(resp, "parsed", None)
                    if isinstance(parsed, schema):
                        return parsed
                    # Fall back to manual validation of the JSON text.
                    text = (getattr(resp, "text", "") or "").strip()
                    if not text:
                        raise ValueError("empty response from model")
                    return schema.model_validate(json.loads(text))

                except (ValidationError, json.JSONDecodeError) as exc:
                    # A schema violation is not worth retrying many times.
                    last_exc = exc
                    sp["error"] = f"schema:{type(exc).__name__}"
                    if attempt >= 1:
                        break
                except Exception as exc:  # noqa: BLE001 - we classify below
                    last_exc = exc
                    sp["error"] = f"{type(exc).__name__}"
                    if not _is_retryable(exc):
                        break

            sleep_s = min(2 ** attempt + random.random(), 8.0)
            log().warning("gemini retry step=%s attempt=%s in %.1fs: %s", step, attempt, sleep_s, last_exc)
            time.sleep(sleep_s)

        raise RuntimeError(f"Gemini call failed at step={step}: {last_exc}") from last_exc


def _is_retryable(exc: Exception) -> bool:
    blob = f"{type(exc).__name__} {exc}".lower()
    return any(tok in blob for tok in _RETRYABLE)


def _usage_tokens(resp) -> int:
    usage = getattr(resp, "usage_metadata", None)
    if not usage:
        return 0
    total = getattr(usage, "total_token_count", None)
    if total:
        return int(total)
    return int(getattr(usage, "prompt_token_count", 0) or 0) + int(
        getattr(usage, "candidates_token_count", 0) or 0
    )
