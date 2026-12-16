import os
import time
from contextlib import nullcontext
from itertools import product

import jwt
import lamindb_setup as ln_setup
import pytest
from django.db import connection, transaction
from django.db.utils import ProgrammingError
from lamindb_setup.core._db_token import db_token_manager
from lamindb_setup.core._hub_core import access_db

assert os.environ["LAMIN_ENV"] == "local"

ln_setup.connect("instance_test")

isettings = ln_setup.settings.instance

# check extra parameters for s3 managed buckets
# this is populated by create_instance imported from laminhub
assert (
    isettings.storage.root.storage_options["s3_additional_kwargs"][
        "ServerSideEncryption"
    ]
    == "AES256"
)

assert isettings._fine_grained_access
assert isettings._db_permissions == "jwt"
assert isettings._api_url is not None

storage_record = isettings.storage.record

isettings.storage._record = None
with transaction.atomic():
    assert isettings.storage.record.id == storage_record.id

# Exercise both transaction entry points after inheriting another session's defaults.
inherited_settings = (
    "SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY",
    "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE",
    "SET statement_timeout = '5min'",
    "SET lock_timeout = '5min'",
    "SET idle_in_transaction_session_timeout = '5min'",
    "SET search_path = pg_catalog",
)
for use_atomic, inherited_sql in product(
    (False, True), (*inherited_settings, ";".join(inherited_settings))
):
    with connection.connection.cursor() as cur:
        cur.execute(inherited_sql)
    with transaction.atomic() if use_atomic else nullcontext():
        with connection.cursor() as cur:
            cur.execute("""
                SELECT current_setting('transaction_read_only'),
                       current_setting('transaction_isolation')
            """)
            assert cur.fetchone() == ("off", "read committed")
            cur.execute("""
                SELECT name FROM pg_settings
                WHERE name IN ('statement_timeout', 'lock_timeout',
                               'idle_in_transaction_session_timeout', 'search_path')
                  AND setting <> reset_val
            """)
            assert cur.fetchall() == []

# check directly
assert db_token_manager.tokens

with connection.cursor() as cur:
    cur.execute("SELECT * FROM check_access();")

# check available spaces call
assert isettings.available_spaces

# check not read-only connection
assert not isettings.is_read_only_connection

# run debug function for coverage
ln_setup.settings._debug_db_access()

# check token is present and returned by _get_db_token
assert ln_setup.settings._get_db_token() is not None
assert ln_setup.settings._get_db_token("default") is not None

# check reset
db_token_manager.reset()
assert not db_token_manager.tokens

# check after reset: set_token already created pg_temp.access on this connection,
# and ON COMMIT DELETE ROWS leaves it empty, so check_access denies with "no access"
with pytest.raises(ProgrammingError) as error, connection.cursor() as cur:
    cur.execute("SELECT * FROM check_access();")
assert "no access: this account has no permissions on this instance" in error.exconly()
# check calling access_db with a dict
instance_dict = {
    "owner": isettings.owner,
    "name": isettings.name,
    "id": isettings._id.hex,
    "api_url": isettings.api_url,
}
access_db(instance_dict)
# check calling access_db with anonymous user
ln_setup.settings.user.handle = "anonymous"
with pytest.raises(RuntimeError):
    access_db(isettings)
# check with providing access_token explicitly
access_db(isettings, ln_setup.settings.user.access_token)
# check specifying an env token via an env variable
os.environ["LAMIN_DB_TOKEN"] = jwt.encode(
    {"exp": time.time() + 3600}, "secret", algorithm="HS256"
)
assert access_db(isettings) == os.environ["LAMIN_DB_TOKEN"]
# expired env token is ignored
os.environ["LAMIN_DB_TOKEN"] = jwt.encode(
    {"exp": time.time() - 1}, "secret", algorithm="HS256"
)
assert (
    access_db(isettings, ln_setup.settings.user.access_token)
    != os.environ["LAMIN_DB_TOKEN"]
)
# undecodable env token is ignored
os.environ["LAMIN_DB_TOKEN"] = "not-a-jwt"
assert (
    access_db(isettings, ln_setup.settings.user.access_token)
    != os.environ["LAMIN_DB_TOKEN"]
)
