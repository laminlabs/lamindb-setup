from __future__ import annotations

import json
import os
import threading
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
    if access_token is None and renew_token:
        # Caller asked to mint now, including when exp is still in the future.
        ensure_access_token(force=True, fallback_env=fallback_env)
    hub = connect_hub(fallback_env=fallback_env)
    if access_token is None:
        from lamindb_setup import settings

        access_token = settings.user.access_token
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


# One mint at a time. Waiters reuse a token another thread just stored.
_access_token_lock = threading.Lock()


def ensure_access_token(
    *, force: bool = False, fallback_env: bool | None = None
) -> str:
    """Return a usable access token, minting one when required.

    Mint before ``exp`` and when ``force`` is set. ``force`` covers a token the
    server rejected or invalidated while ``exp`` is still in the future. After
    every requested mint fails, a token the server would still accept by
    ``exp`` is returned unchanged unless ``force`` is set.

    ``fallback_env`` selects one connector. ``None`` tries the primary
    connector, then the fallback connector.
    """
    from lamindb_setup import settings

    user = settings.user
    observed = user.access_token
    if not force and observed is not None and not user.access_token_needs_refresh():
        return observed

    connectors = (fallback_env,) if fallback_env is not None else (False, True)
    with _access_token_lock:
        user = settings.user
        current = user.access_token
        if not force and current is not None and not user.access_token_needs_refresh():
            return current
        # Another caller already replaced the token this call was forced to renew.
        if (
            force
            and current is not None
            and current != observed
            and not user.access_token_needs_refresh()
        ):
            return current

        last_error: Exception | None = None
        for env in connectors:
            try:
                new_token = get_access_token(
                    user.email,
                    user.password,
                    user.api_key,
                    fallback_env=env,
                )
            except ApiKeyError as error:
                # refreshing with an unusable API key cannot succeed; do not retry
                raise error from None
            except Exception as exception:
                logger.warning(f"failed to renew token: {exception}")
                last_error = exception
                continue
            if new_token is None:
                # no credentials stored; the other connector cannot mint either
                break
            user.access_token = new_token
            save_user_settings(user)
            return new_token

        if (
            not force
            and user.access_token is not None
            and user.access_token_still_valid() is True
        ):
            logger.warning(
                "failed to renew the access token before it expired; "
                "using the current token"
            )
            return user.access_token
        if last_error is not None:
            raise last_error
        raise NoAccessTokenError(
            "No lamindb access token available. Please login: `lamin login`"
        )


def _call_with_token(fn, kwargs, *, fallback_env: bool, access_token: str | None):
    client = None
    try:
        client = connect_hub_with_auth(
            fallback_env=fallback_env, access_token=access_token
        )
        return fn(**kwargs, client=client)
    finally:
        if client is not None:
            client.auth.sign_out(options={"scope": "local"})


def call_with_fallback_auth(
    callable,
    **kwargs,
):
    access_token = kwargs.pop("access_token", None)
    if access_token is not None:
        return _call_with_token(
            callable, kwargs, fallback_env=False, access_token=access_token
        )

    from lamindb_setup import settings

    # Proactive mint when exp says so. A token that is still inside its real
    # exp is kept when that mint fails. An expired token tries the fallback
    # connector before the call is attempted.
    attempted_refresh = False
    try:
        if settings.user.access_token_needs_refresh():
            attempted_refresh = True
            ensure_access_token(force=False, fallback_env=False)
    except ApiKeyError as error:
        raise error from None
    except Exception:
        ensure_access_token(force=False, fallback_env=True)
        return _call_with_token(callable, kwargs, fallback_env=True, access_token=None)

    try:
        return _call_with_token(callable, kwargs, fallback_env=False, access_token=None)
    except ApiKeyError as error:
        raise error from None
    except NoAccessTokenError:
        raise
    except Exception:
        # Hub auth errors are not a stable exception type, and the server can
        # invalidate a token before exp. Mint once and retry the primary
        # connector. A mint that already happened for this call is reused on
        # the fallback connector. A JWT-only user cannot mint; that token is
        # still inside exp, so the fallback connector uses it.
        if not attempted_refresh:
            try:
                ensure_access_token(force=True, fallback_env=False)
                return _call_with_token(
                    callable, kwargs, fallback_env=False, access_token=None
                )
            except ApiKeyError as error:
                raise error from None
            except NoAccessTokenError:
                if settings.user.access_token is None:
                    raise
            except Exception:
                pass
        if settings.user.access_token_needs_refresh():
            ensure_access_token(force=False, fallback_env=True)
        return _call_with_token(callable, kwargs, fallback_env=True, access_token=None)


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
    tried_refresh = False
    if renew_token:
        from lamindb_setup import settings

        if settings.user.access_token_needs_refresh():
            tried_refresh = True
            try:
                access_token = ensure_access_token(force=False)
            except ApiKeyError as error:
                raise error from None
            except Exception:
                # Minting failed. The request still goes out with the token we have.
                pass

    with httpx_client() as client:
        make_request = getattr(client, method)

        def send(token: str | None):
            return make_request(
                url,
                headers=_headers_with_token(headers, token),
                timeout=timeout,
                **kwargs,
            )

        response = send(access_token)
        # 401 is how this HTTP API reports a rejected token, including one the
        # server invalidated before exp. Refresh once and retry. A proactive
        # mint above already had its chance.
        status_code = response.status_code
        if (
            renew_token
            and not tried_refresh
            and isinstance(status_code, int)
            and status_code == 401
        ):
            try:
                new_token = ensure_access_token(force=True)
            except ApiKeyError as error:
                raise error from None
            except Exception:
                return response
            if new_token not in (None, access_token):
                response = send(new_token)
    return response
