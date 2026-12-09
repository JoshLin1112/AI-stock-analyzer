"""Chat interface for the remote OpenAI-compatible model server."""

import json
import logging
import time
from pathlib import Path
from typing import Any, Dict, List, Optional

import requests

from config import Config

logger = logging.getLogger("StockNewsCrawler")

RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


def api_key() -> str:
    if not Config.LLM_API_KEY_FILE:
        raise ValueError("LLM_API_KEY_FILE is required for the remote LLM")
    key = Path(Config.LLM_API_KEY_FILE).read_text(encoding="utf-8").strip()
    if not key:
        raise ValueError("LLM_API_KEY_FILE is empty")
    return key


def chat(
    model: str,
    messages: List[Dict[str, str]],
    response_format: Optional[Dict[str, Any]] = None,
    temperature: Optional[float] = None,
    max_tokens: int = 2048,
    max_retries: int = 3,
) -> Dict[str, Any]:
    """Send a chat completion request with optional structured output and retries."""
    payload: Dict[str, Any] = {
        "model": model,
        "messages": messages,
        "stream": False,
        "reasoning_effort": "none",
        "max_tokens": max_tokens,
    }
    if response_format is not None:
        payload["response_format"] = response_format
    if temperature is not None:
        payload["temperature"] = temperature

    headers = {"Authorization": f"Bearer {api_key()}"}
    url = f"{Config.LLM_BASE_URL}/chat/completions"

    last_error: Optional[Exception] = None
    for attempt in range(1, max_retries + 1):
        try:
            response = requests.post(url, headers=headers, json=payload, timeout=180)
            if response.status_code in RETRYABLE_STATUS_CODES and attempt < max_retries:
                wait = 2 ** (attempt - 1)
                logger.warning(
                    f"LLM server returned HTTP {response.status_code}, retrying in {wait}s "
                    f"(attempt {attempt}/{max_retries})"
                )
                time.sleep(wait)
                continue
            response.raise_for_status()
            message = response.json()["choices"][0]["message"]
            if not message.get("content"):
                raise ValueError("LLM returned an empty answer")
            return {"message": message}
        except (requests.RequestException, ValueError) as exc:
            last_error = exc
            if attempt < max_retries:
                wait = 2 ** (attempt - 1)
                logger.warning(
                    f"LLM request failed ({exc}), retrying in {wait}s "
                    f"(attempt {attempt}/{max_retries})"
                )
                time.sleep(wait)
            else:
                raise

    raise RuntimeError(f"LLM request failed after {max_retries} attempts: {last_error}")


def chat_json(
    model: str,
    messages: List[Dict[str, str]],
    schema_name: str,
    schema: Dict[str, Any],
    temperature: float = 0.1,
    max_tokens: int = 1536,
) -> Dict[str, Any]:
    """Request a strict JSON Schema structured output and return the parsed dict."""
    response_format = {
        "type": "json_schema",
        "json_schema": {
            "name": schema_name,
            "strict": True,
            "schema": schema,
        },
    }
    response = chat(
        model=model,
        messages=messages,
        response_format=response_format,
        temperature=temperature,
        max_tokens=max_tokens,
    )
    content = response["message"]["content"].strip()
    return json.loads(content)


def check_remote_model() -> None:
    """Fail early if the configured remote model is unavailable."""
    if not Config.LLM_BASE_URL or not Config.LLM_MODEL:
        raise ValueError("Set LLM_BASE_URL and LLM_MODEL")
    response = requests.get(
        f"{Config.LLM_BASE_URL}/models",
        headers={"Authorization": f"Bearer {api_key()}"},
        timeout=10,
    )
    response.raise_for_status()
    models = [item["id"] for item in response.json().get("data", [])]
    if Config.LLM_MODEL not in models:
        raise ValueError(f"Model {Config.LLM_MODEL} not found on remote server: {models}")
