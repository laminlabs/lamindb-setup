from __future__ import annotations

import time
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, patch

import pytest
from lamindb_setup.core._hub_client import (
    _warn_if_api_key_expiring,
    call_with_fallback_auth,
    get_access_token,
    request_with_auth,
)
from lamindb_setup.errors import ApiKeyError, ApiKeyExpired, ApiKeyNotFound
from supabase_functions.errors import FunctionsHttpError

NOW = datetime(2026, 8, 25, 17, 23, 14, 401936, tzinfo=UTC)


def _supabase_expires_at(days: int) -> str:
    dt = NOW + timedelta(days=days)
    return dt.strftime("%Y-%m-%d %H:%M:%S.%f") + "+00"


@pytest.mark.parametrize(
    ("expires_at", "expected"),
    [
        (_supabase_expires_at(0), "API key expires in 0 days"),
        (_supabase_expires_at(1), "API key expires in 1 day"),
        (_supabase_expires_at(7), "API key expires in 7 days"),
        (_supabase_expires_at(8), None),
        (_supabase_expires_at(-1), None),
        ("2026-08-11 17:23:14.401936+00", None),
        ("not-a-date", None),
    ],
)
def test_warn_if_api_key_expiring(expires_at, expected):
    with (
        patch(
            "lamindb_setup.core._hub_client.datetime", wraps=datetime
        ) as mock_datetime,
        patch("lamindb_setup.core._hub_client.logger.warning") as warning,
    ):
        mock_datetime.now.return_value = NOW
        _warn_if_api_key_expiring(expires_at)
    if expected is None:
        warning.assert_not_called()
    else:
        warning.assert_called_once_with(expected)


@pytest.mark.parametrize(
    ("hub_message", "error_type"),
    [
        ("API key has expired.", ApiKeyExpired),
        ("API key not found.", ApiKeyNotFound),
    ],
)
def test_get_access_token_raises_api_key_error(hub_message, error_type):
    hub = MagicMock()
    hub.functions.invoke.side_effect = FunctionsHttpError(hub_message)
    with (
        patch("lamindb_setup.core._hub_client.connect_hub", return_value=hub),
        pytest.raises(error_type) as exc_info,
    ):
        get_access_token(api_key="bad-key")
    assert isinstance(exc_info.value, ApiKeyError)
    assert exc_info.value.__cause__ is None
    hub.auth.sign_out.assert_called_once()


def test_get_access_token_does_not_treat_jwt_expired_as_api_key_error():
    hub = MagicMock()
    hub.functions.invoke.side_effect = FunctionsHttpError("JWT expired")
    with (
        patch("lamindb_setup.core._hub_client.connect_hub", return_value=hub),
        pytest.raises(FunctionsHttpError, match="JWT expired"),
    ):
        get_access_token(api_key="some-key")


@pytest.mark.parametrize("error_type", [ApiKeyExpired, ApiKeyNotFound])
def test_call_with_fallback_auth_stops_retries_on_api_key_error(error_type):
    api_key_error = error_type()
    connects: list[bool] = []

    def fake_connect(**kwargs):
        connects.append(kwargs["fallback_env"])
        return MagicMock()

    def fail_with_jwt(*, client):
        raise FunctionsHttpError("JWT expired")

    settings = MagicMock()
    settings.user.access_token_needs_refresh.return_value = False
    with (
        patch(
            "lamindb_setup.core._hub_client.connect_hub_with_auth",
            side_effect=fake_connect,
        ),
        patch(
            "lamindb_setup.core._hub_client.get_access_token", side_effect=api_key_error
        ) as mint,
        patch("lamindb_setup.settings", settings),
        pytest.raises(error_type) as exc_info,
    ):
        call_with_fallback_auth(fail_with_jwt)

    assert exc_info.value is api_key_error
    assert exc_info.value.__cause__ is None
    assert connects == [False]
    assert mint.call_count == 1
    assert mint.call_args.kwargs["fallback_env"] is False


@pytest.mark.parametrize("error_type", [ApiKeyExpired, ApiKeyNotFound])
def test_call_with_fallback_auth_renews_before_call_when_token_needs_refresh(
    error_type,
):
    api_key_error = error_type()
    settings = MagicMock()
    settings.user.access_token_needs_refresh.return_value = True
    with (
        patch("lamindb_setup.core._hub_client.connect_hub_with_auth") as connect,
        patch(
            "lamindb_setup.core._hub_client.get_access_token", side_effect=api_key_error
        ) as mint,
        patch("lamindb_setup.settings", settings),
        pytest.raises(error_type) as exc_info,
    ):
        call_with_fallback_auth(lambda *, client: None)

    assert exc_info.value is api_key_error
    connect.assert_not_called()
    assert mint.call_count == 1
    assert mint.call_args.kwargs["fallback_env"] is False


def test_request_with_auth_refreshes_on_primary_before_request():
    response = MagicMock()
    client = MagicMock()
    client.get.return_value = response
    settings = MagicMock()
    settings.user.access_token_needs_refresh.return_value = True

    with (
        patch("lamindb_setup.core._hub_client.httpx_client") as httpx_client,
        patch(
            "lamindb_setup.core._hub_client.get_access_token", return_value="new-token"
        ) as renew,
        patch("lamindb_setup.core._hub_client.save_user_settings"),
        patch("lamindb_setup.settings", settings),
    ):
        httpx_client.return_value.__enter__.return_value = client
        result = request_with_auth("https://example.test", "get", "old-token", True)

    assert result is response
    assert renew.call_count == 1
    assert renew.call_args.kwargs["fallback_env"] is False
    client.get.assert_called_once_with(
        "https://example.test",
        headers={"Authorization": "Bearer new-token"},
        timeout=12,
    )


def test_request_with_auth_uses_fallback_after_primary_mint_fails():
    response = MagicMock()
    client = MagicMock()
    client.get.return_value = response
    settings = MagicMock()
    settings.user.access_token_needs_refresh.return_value = True

    def renew(*_args, fallback_env=False):
        if not fallback_env:
            raise RuntimeError("primary down")
        return "fallback-token"

    with (
        patch("lamindb_setup.core._hub_client.httpx_client") as httpx_client,
        patch("lamindb_setup.core._hub_client.get_access_token", side_effect=renew),
        patch("lamindb_setup.core._hub_client.save_user_settings"),
        patch("lamindb_setup.settings", settings),
    ):
        httpx_client.return_value.__enter__.return_value = client
        result = request_with_auth("https://example.test", "get", "old-token", True)

    assert result is response
    client.get.assert_called_once_with(
        "https://example.test",
        headers={"Authorization": "Bearer fallback-token"},
        timeout=12,
    )


def test_request_with_auth_keeps_token_when_both_mints_fail():
    response = MagicMock()
    client = MagicMock()
    client.get.return_value = response
    settings = MagicMock()
    settings.user.access_token_needs_refresh.return_value = True

    with (
        patch("lamindb_setup.core._hub_client.httpx_client") as httpx_client,
        patch(
            "lamindb_setup.core._hub_client.get_access_token",
            side_effect=RuntimeError("down"),
        ),
        patch("lamindb_setup.settings", settings),
    ):
        httpx_client.return_value.__enter__.return_value = client
        result = request_with_auth("https://example.test", "get", "old-token", True)

    assert result is response
    client.get.assert_called_once_with(
        "https://example.test",
        headers={"Authorization": "Bearer old-token"},
        timeout=12,
    )


def test_request_with_auth_does_not_try_fallback_for_api_key_error():
    settings = MagicMock()
    settings.user.access_token_needs_refresh.return_value = True

    with (
        patch("lamindb_setup.core._hub_client.httpx_client") as httpx_client,
        patch(
            "lamindb_setup.core._hub_client.get_access_token",
            side_effect=ApiKeyExpired(),
        ) as renew,
        patch("lamindb_setup.settings", settings),
        pytest.raises(ApiKeyExpired),
    ):
        request_with_auth("https://example.test", "get", "old-token", True)

    assert renew.call_count == 1
    assert renew.call_args.kwargs["fallback_env"] is False
    httpx_client.assert_not_called()


def test_request_with_auth_refreshes_unreadable_token():
    from lamindb_setup.core._settings_user import UserSettings

    user = UserSettings(handle="tester", access_token="header.payload.signature")
    assert user.access_token_needs_refresh()
    response = MagicMock()
    client = MagicMock()
    client.get.return_value = response
    settings = MagicMock()
    settings.user = user

    with (
        patch("lamindb_setup.core._hub_client.httpx_client") as httpx_client,
        patch(
            "lamindb_setup.core._hub_client.get_access_token", return_value="new-token"
        ) as renew,
        patch("lamindb_setup.core._hub_client.save_user_settings"),
        patch("lamindb_setup.settings", settings),
    ):
        httpx_client.return_value.__enter__.return_value = client
        result = request_with_auth(
            "https://example.test", "get", user.access_token, True
        )

    assert result is response
    assert renew.call_count == 1
    assert renew.call_args.kwargs["fallback_env"] is False
    client.get.assert_called_once_with(
        "https://example.test",
        headers={"Authorization": "Bearer new-token"},
        timeout=12,
    )


def test_request_with_auth_skips_refresh_when_token_is_current():
    response = MagicMock()
    client = MagicMock()
    client.post.return_value = response
    settings = MagicMock()
    settings.user.access_token_needs_refresh.return_value = False

    with (
        patch("lamindb_setup.core._hub_client.httpx_client") as httpx_client,
        patch("lamindb_setup.core._hub_client.get_access_token") as renew,
        patch("lamindb_setup.settings", settings),
    ):
        httpx_client.return_value.__enter__.return_value = client
        result = request_with_auth(
            "https://example.test",
            "post",
            "current-token",
            True,
            json={"path": "s3://bucket/key"},
        )

    assert result is response
    renew.assert_not_called()
    client.post.assert_called_once_with(
        "https://example.test",
        headers={"Authorization": "Bearer current-token"},
        timeout=12,
        json={"path": "s3://bucket/key"},
    )


def _token_expiring_in(seconds: int) -> str:
    from jwt import encode

    token = encode(
        {"exp": int(time.time()) + seconds}, "test-secret", algorithm="HS256"
    )
    if isinstance(token, bytes):
        return token.decode()
    return token


def test_request_with_auth_retries_with_refreshed_token_on_401():
    rejected = MagicMock(status_code=401)
    accepted = MagicMock(status_code=200)
    client = MagicMock()
    client.get.side_effect = [rejected, accepted]
    settings = MagicMock()
    settings.user.access_token_needs_refresh.return_value = False

    with (
        patch("lamindb_setup.core._hub_client.httpx_client") as httpx_client,
        patch(
            "lamindb_setup.core._hub_client.get_access_token", return_value="new-token"
        ) as renew,
        patch("lamindb_setup.core._hub_client.save_user_settings"),
        patch("lamindb_setup.settings", settings),
    ):
        httpx_client.return_value.__enter__.return_value = client
        result = request_with_auth("https://example.test", "get", "old-token", True)

    assert result is accepted
    assert renew.call_count == 1
    assert renew.call_args.kwargs["fallback_env"] is False
    assert client.get.call_args_list[1].kwargs["headers"] == {
        "Authorization": "Bearer new-token"
    }


def test_request_with_auth_retries_401_when_primary_mint_fails():
    rejected = MagicMock(status_code=401)
    accepted = MagicMock(status_code=200)
    client = MagicMock()
    client.get.side_effect = [rejected, accepted]
    settings = MagicMock()
    settings.user.access_token_needs_refresh.return_value = False

    def renew(*_args, fallback_env=False):
        if not fallback_env:
            raise RuntimeError("primary down")
        return "fallback-token"

    with (
        patch("lamindb_setup.core._hub_client.httpx_client") as httpx_client,
        patch(
            "lamindb_setup.core._hub_client.get_access_token", side_effect=renew
        ) as mint,
        patch("lamindb_setup.core._hub_client.save_user_settings"),
        patch("lamindb_setup.settings", settings),
    ):
        httpx_client.return_value.__enter__.return_value = client
        result = request_with_auth("https://example.test", "get", "old-token", True)

    assert result is accepted
    assert _mint_envs(mint) == [False, True]
    assert client.get.call_args_list[1].kwargs["headers"] == {
        "Authorization": "Bearer fallback-token"
    }


def test_request_with_auth_does_not_mint_again_when_refreshed_token_is_rejected():
    response = MagicMock(status_code=401)
    client = MagicMock()
    client.get.return_value = response
    settings = MagicMock()
    settings.user.access_token_needs_refresh.return_value = True

    with (
        patch("lamindb_setup.core._hub_client.httpx_client") as httpx_client,
        patch(
            "lamindb_setup.core._hub_client.get_access_token", return_value="new-token"
        ) as renew,
        patch("lamindb_setup.core._hub_client.save_user_settings"),
        patch("lamindb_setup.settings", settings),
    ):
        httpx_client.return_value.__enter__.return_value = client
        result = request_with_auth("https://example.test", "get", "old-token", True)

    assert result is response
    assert renew.call_count == 1
    assert renew.call_args.kwargs["fallback_env"] is False
    client.get.assert_called_once()


def test_request_with_auth_does_not_refresh_on_non_auth_failure():
    response = MagicMock(status_code=500)
    client = MagicMock()
    client.get.return_value = response
    settings = MagicMock()
    settings.user.access_token_needs_refresh.return_value = False

    with (
        patch("lamindb_setup.core._hub_client.httpx_client") as httpx_client,
        patch("lamindb_setup.core._hub_client.get_access_token") as renew,
        patch("lamindb_setup.settings", settings),
    ):
        httpx_client.return_value.__enter__.return_value = client
        result = request_with_auth("https://example.test", "get", "old-token", True)

    assert result is response
    renew.assert_not_called()
    client.get.assert_called_once()


def _mint_envs(mint) -> list[bool]:
    return [call.kwargs["fallback_env"] for call in mint.call_args_list]


def test_call_with_fallback_auth_uses_current_token_when_early_refresh_fails():
    from lamindb_setup.core._settings_user import UserSettings

    user = UserSettings(handle="tester", access_token=_token_expiring_in(5 * 60))
    assert user.access_token_needs_refresh()
    assert user.access_token_within_early_refresh_window()
    connects: list[bool] = []

    def fake_connect(**kwargs):
        connects.append(kwargs["fallback_env"])
        return MagicMock()

    settings = MagicMock()
    settings.user = user
    with (
        patch(
            "lamindb_setup.core._hub_client.connect_hub_with_auth",
            side_effect=fake_connect,
        ),
        patch(
            "lamindb_setup.core._hub_client.get_access_token",
            side_effect=RuntimeError("mint down"),
        ) as mint,
        patch("lamindb_setup.settings", settings),
        patch("lamindb_setup.core._hub_client.save_user_settings") as save,
    ):
        assert call_with_fallback_auth(lambda *, client: "ok") == "ok"

    assert _mint_envs(mint) == [False]
    assert connects == [False]
    save.assert_not_called()


def test_call_with_fallback_auth_tries_current_token_on_fallback_connector():
    from lamindb_setup.core._settings_user import UserSettings

    user = UserSettings(handle="tester", access_token=_token_expiring_in(5 * 60))
    connects: list[bool] = []
    clients: list[MagicMock] = []

    def fake_connect(**kwargs):
        connects.append(kwargs["fallback_env"])
        client = MagicMock()
        clients.append(client)
        return client

    def run(*, client):
        if client is clients[0]:
            raise RuntimeError("primary call failed")
        return "ok"

    settings = MagicMock()
    settings.user = user
    with (
        patch(
            "lamindb_setup.core._hub_client.connect_hub_with_auth",
            side_effect=fake_connect,
        ),
        patch(
            "lamindb_setup.core._hub_client.get_access_token",
            side_effect=RuntimeError("mint down"),
        ) as mint,
        patch("lamindb_setup.settings", settings),
        patch("lamindb_setup.core._hub_client.save_user_settings"),
    ):
        assert call_with_fallback_auth(run) == "ok"

    assert _mint_envs(mint) == [False, True]
    assert connects == [False, True]


def test_call_with_fallback_auth_reuses_renewed_token_on_fallback():
    from lamindb_setup.core._settings_user import UserSettings

    user = UserSettings(handle="tester", access_token=_token_expiring_in(5 * 60))
    assert user.access_token_needs_refresh()
    connects: list[bool] = []
    clients: list[MagicMock] = []

    def fake_connect(**kwargs):
        connects.append(kwargs["fallback_env"])
        client = MagicMock()
        clients.append(client)
        return client

    def fake_mint(*_args, **_kwargs):
        return _token_expiring_in(60 * 60)

    def run(*, client):
        if client is clients[0]:
            raise RuntimeError("primary call failed")
        return "ok"

    settings = MagicMock()
    settings.user = user
    with (
        patch(
            "lamindb_setup.core._hub_client.connect_hub_with_auth",
            side_effect=fake_connect,
        ),
        patch(
            "lamindb_setup.core._hub_client.get_access_token", side_effect=fake_mint
        ) as mint,
        patch("lamindb_setup.settings", settings),
        patch("lamindb_setup.core._hub_client.save_user_settings") as save,
    ):
        assert call_with_fallback_auth(run) == "ok"

    assert not user.access_token_needs_refresh()
    assert _mint_envs(mint) == [False]
    assert connects == [False, True]
    save.assert_called_once_with(user)


def test_call_with_fallback_auth_refreshes_when_current_token_is_rejected():
    from lamindb_setup.core._settings_user import UserSettings

    user = UserSettings(handle="tester", access_token=_token_expiring_in(60 * 60))
    assert not user.access_token_needs_refresh()
    connects: list[bool] = []
    clients: list[MagicMock] = []

    def fake_connect(**kwargs):
        connects.append(kwargs["fallback_env"])
        client = MagicMock()
        clients.append(client)
        return client

    def fake_mint(*_args, **_kwargs):
        return _token_expiring_in(60 * 60)

    def run(*, client):
        if client is clients[0]:
            raise FunctionsHttpError("JWT expired")
        return "ok"

    settings = MagicMock()
    settings.user = user
    with (
        patch(
            "lamindb_setup.core._hub_client.connect_hub_with_auth",
            side_effect=fake_connect,
        ),
        patch(
            "lamindb_setup.core._hub_client.get_access_token", side_effect=fake_mint
        ) as mint,
        patch("lamindb_setup.settings", settings),
        patch("lamindb_setup.core._hub_client.save_user_settings"),
    ):
        assert call_with_fallback_auth(run) == "ok"

    assert _mint_envs(mint) == [False]
    assert connects == [False, False]


def test_call_with_fallback_auth_uses_jwt_on_fallback_when_nothing_to_mint():
    from lamindb_setup.core._settings_user import UserSettings

    user = UserSettings(handle="tester", access_token=_token_expiring_in(60 * 60))
    assert user.api_key is None
    assert user.password is None
    assert not user.access_token_needs_refresh()
    connects: list[bool] = []
    clients: list[MagicMock] = []

    def fake_connect(**kwargs):
        connects.append(kwargs["fallback_env"])
        client = MagicMock()
        clients.append(client)
        return client

    def run(*, client):
        if client is clients[0]:
            raise PermissionError("no matching row")
        return "updated"

    settings = MagicMock()
    settings.user = user
    with (
        patch(
            "lamindb_setup.core._hub_client.connect_hub_with_auth",
            side_effect=fake_connect,
        ),
        patch(
            "lamindb_setup.core._hub_client.get_access_token", return_value=None
        ) as mint,
        patch("lamindb_setup.settings", settings),
    ):
        assert call_with_fallback_auth(run) == "updated"

    assert _mint_envs(mint) == [False]
    assert connects == [False, True]


def test_call_with_fallback_auth_propagates_fallback_error_when_nothing_to_mint():
    from lamindb_setup.core._settings_user import UserSettings

    user = UserSettings(handle="tester", access_token=_token_expiring_in(60 * 60))
    connects: list[bool] = []
    clients: list[MagicMock] = []
    fallback_error = PermissionError("fallback rejected")

    def fake_connect(**kwargs):
        connects.append(kwargs["fallback_env"])
        client = MagicMock()
        clients.append(client)
        return client

    def run(*, client):
        if client is clients[0]:
            raise PermissionError("no matching row")
        raise fallback_error

    settings = MagicMock()
    settings.user = user
    with (
        patch(
            "lamindb_setup.core._hub_client.connect_hub_with_auth",
            side_effect=fake_connect,
        ),
        patch("lamindb_setup.core._hub_client.get_access_token", return_value=None),
        patch("lamindb_setup.settings", settings),
        pytest.raises(PermissionError) as exc_info,
    ):
        call_with_fallback_auth(run)

    assert exc_info.value is fallback_error
    assert connects == [False, True]


def test_call_with_fallback_auth_does_not_reuse_expired_token_when_refresh_fails():
    from lamindb_setup.core._settings_user import UserSettings

    user = UserSettings(handle="tester", access_token=_token_expiring_in(-60))
    assert user.access_token_needs_refresh()
    assert not user.access_token_still_valid()
    settings = MagicMock()
    settings.user = user
    with (
        patch("lamindb_setup.core._hub_client.connect_hub_with_auth") as connect,
        patch(
            "lamindb_setup.core._hub_client.get_access_token",
            side_effect=RuntimeError("mint down"),
        ) as mint,
        patch("lamindb_setup.settings", settings),
        pytest.raises(RuntimeError, match="mint down"),
    ):
        call_with_fallback_auth(lambda *, client: None)

    connect.assert_not_called()
    assert _mint_envs(mint) == [False, True]
