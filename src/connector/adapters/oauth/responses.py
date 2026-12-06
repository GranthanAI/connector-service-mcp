"""Small helpers for reading an app's HTTP answers in the OAuth adapters."""

from typing import Any

import httpx

from connector.platform.errors import AppRateLimited, AppUnavailable


def json_dict(response: httpx.Response) -> dict[str, Any]:
    try:
        data = response.json()
    except ValueError:
        return {}
    return data if isinstance(data, dict) else {}


def raise_unavailable_or_limited(response: httpx.Response) -> None:
    if response.status_code == 429:
        retry = response.headers.get("retry-after")
        raise AppRateLimited(
            "the app is rate limiting us",
            retry_after=int(retry) if retry and retry.isdigit() else None,
        )
    if response.status_code >= 500:
        raise AppUnavailable("the app had an error")
