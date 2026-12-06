"""Tests for rate-limit errors without a usable token."""

from unittest.mock import patch

import pytest
from requests import Response

from tap_github.authenticator import GitHubTokenAuthenticator
from tap_github.tap import TapGitHub


@pytest.mark.parametrize("auth_token", [None, "rejected-test-token"])
def test_rate_limit_without_a_validated_token(auth_token: str | None) -> None:
    invalid_token = Response()
    invalid_token.status_code = 401
    invalid_token.reason = "Unauthorized"
    invalid_token._content = b'{"message":"Bad credentials"}'

    rate_limit = Response()
    rate_limit.status_code = 403
    rate_limit._content = b'{"message":"API rate limit exceeded"}'
    rate_limit.url = "https://api.github.com/repos/example/repo"

    with (
        patch.object(GitHubTokenAuthenticator, "get_env", return_value={}),
        patch("tap_github.authenticator.requests.get", return_value=invalid_token),
        pytest.raises(
            RuntimeError, match="No validated GitHub access token is available"
        ),
    ):
        tap = TapGitHub(
            config={"repositories": ["example/repo"], "auth_token": auth_token}
        )
        tap.streams["repositories"].validate_response(rate_limit)
