"""Tests for GitHub dependency-graph links."""

from unittest.mock import Mock

import pytest
import requests

from tap_github.scraping import scrape_dependents


@pytest.mark.parametrize(
    ("href", "expected_url"),
    [
        (None, "https://github.com/owner/project/network/dependents"),
        (
            "?package_id=123",
            "https://github.com/owner/project/network/dependents?package_id=123",
        ),
        (
            "/owner/project/network/dependents?package_id=123",
            "https://github.com/owner/project/network/dependents?package_id=123",
        ),
    ],
)
def test_scrape_dependents_resolves_package_urls(monkeypatch, href, expected_url):
    response = requests.Response()
    response.url = "https://github.com/owner/project/network/dependents"
    response._content = (
        f'<a class="select-menu-item" href="{href}">Package</a>'.encode()
        if href is not None
        else b""
    )
    session = Mock()
    session.get.return_value.content = b"<html></html>"
    monkeypatch.setattr(requests, "Session", lambda: session)

    assert list(scrape_dependents(response)) == []
    session.get.assert_called_once_with(expected_url)
