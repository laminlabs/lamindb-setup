from __future__ import annotations

import json
import os
import warnings
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Literal
from urllib.request import urlretrieve

import httpx
from django.utils.dateparse import parse_datetime
from httpx_retries import Retry, RetryTransport
from supabase import Client, ClientOptions, create_client

from lamindb_setup.errors import (
    ApiKeyError,
    ApiKeyExpired,
    ApiKeyNotFound,
    NoAccessTokenError,
)

from ._logger import logger
from ._settings_save import save_user_settings
from ._settings_store import Connector


def load_fallback_connector() -> Connector:
    url = "https://lamin-site-assets.s3.amazonaws.com/connector.env"
    connector_file, _ = urlretrieve(url)
    return Connector.from_env_file(connector_file, "")


PROD_URL = "https://hub.lamin.ai"
PROD_ANON_KEY = "sb_publishable_YVa4h8hQ-yBhXpfa2cP39w_PhoLW6Nu"


class Environment:
    def __init__(self, fallback: bool = False):
        lamin_env = os.getenv("LAMIN_ENV")
        if lamin_env is None:
            lamin_env = "prod"
        # set public key
        if lamin_env == "prod":
            if not fallback:
                url = PROD_URL
                key = PROD_ANON_KEY
            else:
                connector = load_fallback_connector()
                url = connector.url
                key = connector.key
        elif lamin_env == "staging":
            url = "https://amvrvdwndlqdzgedrqdv.supabase.co"
            key = "sb_publishable_amVjtilv_Yj4VmGLmxtq6A_sYlLoQx5"
        elif lamin_env == "staging-test":
            url = "https://iugyyajllqftbpidapak.supabase.co"
            key = "sb_publishable_XmXroXqTLQw-eeT5kysCww_k8vJv-4L"
        elif lamin_env == "prod-test":
            url = "https://xtdacpwiqwpbxsatoyrv.supabase.co"
            key = "sb_publishable_G-pyO5aW6VFErTzJyVvM5w_NAv1_Mf7"
        else:
            url = os.environ["SUPABASE_API_URL"]
            key = os.environ["SUPABASE_ANON_KEY"]
        self.lamin_env: str = lamin_env
        self.supabase_api_url: str = url
        self.supabase_anon_key: str = key


DEFAULT_TIMEOUT = 12


# needed to log retries
class LogRetry(Retry):
    def increment(self):
        new = super().increment()
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        # new.attempts_made is the 1-based retry count
        logger.warning(f"{now} HTTP retry attempt {new.attempts_made}/{new.total}")
        return new


# see the comment in connect_hub for why we ignore these deprecations
# here this is needed to avoid warnings leaking in multi-threaded environments
_FILTER_WARNINGS_MODULES = ("supabase", "supabase_functions", "postgrest")
for module_pattern in _FILTER_WARNINGS_MODULES:
    warnings.filterwarnings(
        "ignore",
        category=DeprecationWarning,
        module=rf"^{module_pattern}(\.|$)",
    )


# runs ~0.5s
def connect_hub(
    fallback_env: bool = False, client_options: ClientOptions | None = None
) -> Client:
    env = Environment(fallback=fallback_env)
    if client_options is None:
        client_options = ClientOptions(
            auto_refresh_token=False,
            function_client_timeout=DEFAULT_TIMEOUT,
            postgrest_client_timeout=DEFAULT_TIMEOUT,
        )
    # Ignore Supabase deprecations for now because we still rely on this setup path
    # and currently configure timeout here for convenience.
    # We don't want to create a separate httpx client ourselves because we'd then
    # need to replicate proxy handling and env-based proxy map creation.
    # Deprecations don't affect us vecause we upper bound the version of supabase to 2.24.0.
    # here it is needed to avoid pytest tampering with the warnings filter
    with warnings.catch_warnings():
        for module_pattern in _FILTER_WARNINGS_MODULES:
            warnings.filterwarnings(
                "ignore",
                category=DeprecationWarning,
                module=rf"^{module_pattern}(\.|$)",
            )

        client = create_client(
            env.supabase_api_url, env.supabase_anon_key, client_options
        )
        # needed to enable retries for http requests in supabase
        # these are separate clients and need separate transports
        transports = []
        for _ in range(2):
            transports.append(
                RetryTransport(
                    retry=LogRetry(total=2, backoff_factor=0.2),
                    transport=httpx.HTTPTransport(
                        verify=True, http2=False, trust_env=True
                    ),
                )
            )
        # this overwrites transports of existing httpx clients
        # if proxies are set, the default transports that were created on clients init
        # will be used, irrespective of these re-settings
        client.auth._http_client._transport = transports[0]
        client.postgrest.session._transport = transports[1]
        # POST is not retryable by default, but for our functions it should be safe to retry
        client.functions._client._transport = RetryTransport(
            retry=LogRetry(
                total=2,
                backoff_factor=0.2,
                allowed_methods=[
                    "HEAD",
                    "GET",
                    "PUT",
                    "DELETE",
                    "OPTIONS",
                    "TRACE",
                    "POST",
                ],
            ),
            transport=httpx.HTTPTransport(verify=True, http2=False, trust_env=True),
        )
        return client


def connect_hub_with_auth(
    fallback_env: bool = False,
    renew_token: bool = False,
    access_token: str | None = None,
) -> Client:
    hub = connect_hub(fallback_env=fallback_env)
    if access_token is None:
        from lamindb_setup import settings

        user_settings = settings.user

        if renew_token:
            new_token = get_access_token(
                user_settings.email,
                user_settings.password,
                user_settings.api_key,
                fallback_env=fallback_env,
            )
            if new_token is not None:
                user_settings.access_token = new_token
        access_token = user_settings.access_token
    if access_token is None:
        raise NoAccessTokenError(
            "No lamindb access token available. Please login: `lamin login`"
        )
    hub.postgrest.auth(access_token)
    hub.functions.set_auth(access_token)
    return hub


_API_KEY_EXPIRY_WARNING_DAYS = 7


def _warn_if_api_key_expiring(api_key_expires_at: str) -> None:
    expires_at = parse_datetime(api_key_expires_at)
    if expires_at is None:
        return
    if expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=UTC)
    days_left = (expires_at - datetime.now(UTC)).days
    if 0 <= days_left <= _API_KEY_EXPIRY_WARNING_DAYS:
        day_word = "day" if days_left == 1 else "days"
        logger.warning(f"API key expires in {days_left} {day_word}")


def _api_key_error_from_hub(exception: BaseException) -> ApiKeyError | None:
    from supabase_functions.errors import FunctionsHttpError

    # "JWT expired" is a different failure (stale access token) and must not match
    if not isinstance(exception, FunctionsHttpError):
        return None
    message = exception.message.lower()
    if "api key" not in message:
        return None
    if "expired" in message:
        return ApiKeyExpired()
    if "not found" in message:
        return ApiKeyNotFound()
    return None


# runs ~0.5s
def get_access_token(
    email: str | None = None,
    password: str | None = None,
    api_key: str | None = None,
    fallback_env: bool = False,
) -> str | None:
    if api_key is None and (email is None or password is None):
        logger.warning(
            "can not get lamindb access token: no API key or email/password stored"
        )
        return None
    hub = connect_hub(fallback_env=fallback_env)
    try:
        if api_key is not None:
            auth_response = hub.functions.invoke(
                "get-jwt-v1",
                invoke_options={"body": {"api_key": api_key}},
            )
            payload = json.loads(auth_response)
            if api_key_expires_at := payload.get("apiKeyExpiresAt"):
                _warn_if_api_key_expiring(api_key_expires_at)
            return payload["accessToken"]
        auth_response = hub.auth.sign_in_with_password(
            {
                "email": email,
                "password": password,
            }
        )
        return auth_response.session.access_token
    except Exception as e:
        # we need to log the problem here because the exception is usually caught outside
        # in call_with_fallback_auth
        logger.warning(f"failed to get lamindb access token: {e}")
        if api_key_error := _api_key_error_from_hub(e):
            raise api_key_error from None
        raise e
    finally:
        hub.auth.sign_out(options={"scope": "local"})


# Returned by _run_fallback_auth_attempt when another attempt should run.
_RETRY_AUTH_ATTEMPT = object()


def _run_fallback_auth_attempt(fn, kwargs, settings, renew_token, fallback_env):
    client = None
    try:
        client, renewed = _connect_for_attempt(
            renew_token=renew_token, fallback_env=fallback_env
        )
        # Persist a renewed token even if the call below fails, so the next
        # process does not keep using the token that was just replaced.
        if renewed:
            save_user_settings(settings.user)
        return fn(**kwargs, client=client)
    except ApiKeyError as error:
        # refreshing with an unusable API key cannot succeed; do not retry
        raise error from None
    except NoAccessTokenError:
        # only re-raise after a refresh attempt; if renew_token is False,
        # the next iteration will try to refresh the token
        # the fallback attempt reraises this further anyway
        if renew_token or fallback_env:
            raise
        return _RETRY_AUTH_ATTEMPT
    # we use Exception here as the ways in which the client fails upon 401
    # are not consistent and keep changing
    # because we ultimately raise the error, it's OK I'd say
    except Exception as exception:
        if fallback_env:
            raise exception
        return _RETRY_AUTH_ATTEMPT
    finally:
        if client is not None:
            client.auth.sign_out(options={"scope": "local"})


def call_with_fallback_auth(
    callable,
    **kwargs,
):
    access_token = kwargs.pop("access_token", None)

    if access_token is not None:
        client = None
        try:
            client = connect_hub_with_auth(access_token=access_token)
            result = callable(**kwargs, client=client)
        finally:
            if client is not None:
                client.auth.sign_out(options={"scope": "local"})

        return result

    from lamindb_setup import settings

    # A token that needs refresh is minted before the primary call. An expired
    # or unreadable token stays on that path; a token still inside the
    # early-refresh window is used by _connect_for_attempt when minting fails.
    if settings.user.access_token_needs_refresh():
        primary_attempts = [(True, False)]
    else:
        primary_attempts = [(False, False), (True, False)]

    for renew_token, fallback_env in primary_attempts:
        result = _run_fallback_auth_attempt(
            callable, kwargs, settings, renew_token, fallback_env
        )
        if result is not _RETRY_AUTH_ATTEMPT:
            break
    else:
        # Recheck after the primary attempts. A token minted there is already
        # valid, and the fallback connector must use it when it cannot mint.
        renew_on_fallback = settings.user.access_token_needs_refresh()
        result = _run_fallback_auth_attempt(
            callable, kwargs, settings, renew_on_fallback, True
        )
    return result


def _connect_for_attempt(renew_token: bool, fallback_env: bool) -> tuple[Client, bool]:
    """Connect, renewing first when requested.

    Returns the client and whether a new access token was minted.
    During the early-refresh window the current JWT is still valid, so a
    non-credential minting failure connects with that token instead.
    """
    if not renew_token:
        return (
            connect_hub_with_auth(renew_token=False, fallback_env=fallback_env),
            False,
        )

    from lamindb_setup import settings

    try:
        client = connect_hub_with_auth(renew_token=True, fallback_env=fallback_env)
    except (ApiKeyError, NoAccessTokenError):
        raise
    except Exception as exception:
        if settings.user.access_token_within_early_refresh_window() is not True:
            raise
        logger.warning(
            "failed to renew the access token before it expired; "
            f"retrying with the current token ({exception})"
        )
    else:
        return client, True

    return (
        connect_hub_with_auth(renew_token=False, fallback_env=fallback_env),
        False,
    )


def call_with_fallback(
    callable,
    **kwargs,
):
    for fallback_env in [False, True]:
        client = None
        try:
            client = connect_hub(fallback_env=fallback_env)
            result = callable(**kwargs, client=client)
            break
        except Exception as e:
            if fallback_env:
                raise e
        finally:
            if client is not None:
                # in case there was sign in
                client.auth.sign_out(options={"scope": "local"})
    return result


@contextmanager
def httpx_client():
    client = None
    try:
        # local is used in tests
        if os.environ.get("LAMIN_ENV", "prod") == "local":
            from fastapi.testclient import TestClient
            from laminhub_rest.main import app

            client = TestClient(app)
        else:
            transport = RetryTransport(
                retry=LogRetry(total=2, backoff_factor=0.2),
                transport=httpx.HTTPTransport(verify=True, http2=False, trust_env=True),
            )
            # first we create a client to build the proxy map from the env variables
            # if proxies are set, the default transports will be used
            # otherwise the RetryTransport object that we assign below
            client = httpx.Client(trust_env=True)
            client._transport = transport
        yield client
    finally:
        if client is not None:
            client.close()


def _renew_save_token(fallback_env: bool = False) -> str | None:
    from lamindb_setup import settings

    new_token = get_access_token(
        settings.user.email,
        settings.user.password,
        settings.user.api_key,
        fallback_env=fallback_env,
    )
    if new_token is not None:
        settings.user.access_token = new_token
        save_user_settings(settings.user)

    return new_token


def _mint_access_token() -> str | None:
    """Mint on the primary connector, then the fallback connector.

    A connector that returns no token is not retried. A connector that raises
    is skipped, except for an unusable API key, which cannot succeed anywhere.
    """
    for fallback_env in (False, True):
        try:
            new_token = _renew_save_token(fallback_env=fallback_env)
        except ApiKeyError as error:
            raise error from None
        except Exception as exception:
            logger.warning(f"failed to renew token: {exception}")
            continue
        return new_token
    return None


def _headers_with_token(headers: dict, access_token: str | None) -> dict:
    if access_token is None:
        return dict(headers)
    return {**headers, "Authorization": f"Bearer {access_token}"}


def request_with_auth(
    url: str,
    method: Literal["get", "post", "put", "delete", "head", "options"],
    access_token: str | None,
    renew_token: bool,
    **kwargs,
):
    headers = kwargs.pop("headers", {})
    timeout = kwargs.pop("timeout", DEFAULT_TIMEOUT)

    attempted_refresh = False
    if renew_token:
        from lamindb_setup import settings

        if settings.user.access_token_needs_refresh():
            attempted_refresh = True
            if (new_token := _mint_access_token()) is not None:
                access_token = new_token

    with httpx_client() as client:
        make_request = getattr(client, method)
        response = make_request(
            url,
            headers=_headers_with_token(headers, access_token),
            timeout=timeout,
            **kwargs,
        )
        # A JWT can still be inside its exp and be rejected (revoked, re-signed,
        # or corrupted). Refresh once and retry that rejection.
        status_code = response.status_code
        if (
            renew_token
            and not attempted_refresh
            and isinstance(status_code, int)
            and status_code == 401
            and (new_token := _mint_access_token()) not in (None, access_token)
        ):
            response = make_request(
                url,
                headers=_headers_with_token(headers, new_token),
                timeout=timeout,
                **kwargs,
            )
    return response
