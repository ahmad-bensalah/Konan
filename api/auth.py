"""Optional API key for the routes that change data or cost money.

- KONAN_API_KEY not set: every route is open (local development, unchanged behaviour).
- KONAN_API_KEY set: protected routes need `Authorization: Bearer <key>` (the format the
  OpenLineage HTTP transport sends with `auth.type = api_key`) or `X-API-Key: <key>`.
"""

from __future__ import annotations

import hmac
import logging
import os
from typing import Annotated

from dotenv import load_dotenv
from fastapi import Header, HTTPException

logger = logging.getLogger(__name__)
load_dotenv()


def configured_key() -> str:
    return os.environ.get("KONAN_API_KEY", "").strip()


def require_api_key(
    authorization: Annotated[str | None, Header()] = None,
    x_api_key: Annotated[str | None, Header()] = None,
) -> None:
    expected = configured_key()
    if not expected:
        return
    sent = x_api_key or ""
    if not sent and authorization and authorization.lower().startswith("bearer "):
        sent = authorization[7:].strip()
    if not sent or not hmac.compare_digest(sent.encode(), expected.encode()):
        raise HTTPException(status_code=401, detail="Missing or invalid API key (KONAN_API_KEY).")


def warn_if_open() -> None:
    if not configured_key():
        logger.warning(
            "KONAN_API_KEY is not set: import, sync, OpenLineage and /api/ask routes are open. "
            "Set it before exposing Konan beyond localhost."
        )
