"""API endpoints shared by streams and authentication."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Mapping

GITHUB_API_BASE_URL = "https://api.github.com"


def api_base_url(config: Mapping[str, str], default: str = GITHUB_API_BASE_URL) -> str:
    """Return the normalized REST API base from the tap configuration."""
    return config.get("api_url_base", default).rstrip("/")
