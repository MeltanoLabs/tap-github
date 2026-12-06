"""Tests for links on the repository dependents page."""

from unittest.mock import call, patch

import pytest
from requests import Response

from tap_github.scraping import scrape_dependents

PAGE_URL = "http://github.example.invalid:8080/owner/repo/network/dependents"


def make_response(url: str, html: str = "") -> Response:
    """Create a response without making an HTTP request."""
    response = Response()
    response.url = url
    response._content = html.encode()
    return response


@pytest.mark.parametrize(
    ("html", "expected"),
    [
        ("", PAGE_URL),
        (
            '<a class="select-menu-item" href="?package_id=2">Package</a>',
            PAGE_URL + "?package_id=2",
        ),
        (
            '<a class="select-menu-item" '
            'href="/owner/repo/network/dependents?package_id=2">Package</a>',
            PAGE_URL + "?package_id=2",
        ),
        (
            f'<a class="select-menu-item" href="{PAGE_URL}?package_id=2">Package</a>',
            PAGE_URL + "?package_id=2",
        ),
    ],
)
def test_dependents_resolves_package_links(html: str, expected: str) -> None:
    with patch("requests.Session.get", return_value=make_response(expected)) as get:
        assert list(scrape_dependents(make_response(PAGE_URL, html))) == []

    get.assert_called_once_with(expected)


def test_dependents_resolves_pagination_links() -> None:
    next_page = PAGE_URL + "?page=2"
    responses = [
        make_response(
            PAGE_URL, '<div class="paginate-container"><a href="?page=2">Next</a></div>'
        ),
        make_response(next_page),
    ]
    with (
        patch("requests.Session.get", side_effect=responses) as get,
        patch("tap_github.scraping.time.sleep"),
    ):
        assert list(scrape_dependents(make_response(PAGE_URL))) == []

    assert get.call_args_list == [call(PAGE_URL), call(next_page)]


def test_dependents_rejects_package_links_to_a_different_server() -> None:
    response = make_response(
        PAGE_URL,
        '<a class="select-menu-item" href="https://elsewhere.invalid/">Package</a>',
    )
    with (
        patch("requests.Session.get") as get,
        pytest.raises(ValueError, match="same server"),
    ):
        list(scrape_dependents(response))

    get.assert_not_called()
