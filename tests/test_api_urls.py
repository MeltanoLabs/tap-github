"""Check API URLs through the tap's installed streams."""

from unittest.mock import MagicMock, patch

import pytest

from tap_github.tap import TapGitHub


@pytest.mark.parametrize(
    ("config", "rest_url", "graphql_url", "website_url"),
    [
        (
            {},
            "https://api.github.com",
            "https://api.github.com/graphql",
            "https://github.com",
        ),
        (
            {"api_url_base": "https://github.example.invalid/api/v3"},
            "https://github.example.invalid/api/v3",
            "https://github.example.invalid/api/graphql",
            "https://github.example.invalid",
        ),
        (
            {"api_url_base": "https://github.example.invalid/api/v3/"},
            "https://github.example.invalid/api/v3",
            "https://github.example.invalid/api/graphql",
            "https://github.example.invalid",
        ),
    ],
)
def test_api_urls(
    config: dict, rest_url: str, graphql_url: str, website_url: str
) -> None:
    with patch(
        "requests.sessions.Session.request",
        side_effect=AssertionError("Unexpected HTTP request"),
    ):
        tap = TapGitHub(config={"repositories": ["example/repo"], **config})

    assert tap.streams["repositories"].url_base == rest_url
    assert tap.streams["stargazers"].url_base == graphql_url
    assert tap.streams["extra_metrics"].url_base == website_url
    assert tap.streams["dependents"].url_base == website_url


@pytest.mark.parametrize("use_app", [False, True])
def test_authentication_uses_enterprise_api_base(use_app: bool) -> None:
    api_url = "https://github.example.invalid/api/v3"
    config = {
        "repositories": ["example/repo"],
        "api_url_base": api_url + "/",
    }
    if use_app:
        config["auth_app_keys"] = ["app-id;;test-key"]
    else:
        config["auth_token"] = "test-token"

    installations = MagicMock()
    installations.json.return_value = [{"id": "installation-id"}]
    app_token = MagicMock(status_code=201)
    app_token.json.return_value = {"token": "test-token"}

    with (
        patch(
            "tap_github.authenticator.GitHubTokenAuthenticator.get_env",
            return_value={},
        ),
        patch("tap_github.authenticator.generate_jwt_token", return_value="test-jwt"),
        patch("tap_github.authenticator.requests.get") as get,
        patch("tap_github.authenticator.requests.post", return_value=app_token) as post,
    ):
        if use_app:
            get.side_effect = [installations, MagicMock(), MagicMock()]
        tap = TapGitHub(config=config)
        assert tap.streams["stargazers"].authenticator.active_token is not None

    expected_get_urls = [api_url + "/rate_limit"]
    if use_app:
        expected_get_urls = [
            api_url + "/app/installations",
            api_url + "/rate_limit",
            api_url + "/rate_limit",
        ]
        assert post.call_args.args[0] == (
            api_url + "/app/installations/installation-id/access_tokens"
        )
    else:
        post.assert_not_called()
    assert [call.kwargs["url"] for call in get.call_args_list] == expected_get_urls
