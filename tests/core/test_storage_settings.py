from uuid import UUID

import pytest
from lamindb_setup import login, logout
from lamindb_setup.core._hub_core import get_default_bucket_for_instance
from lamindb_setup.core._settings_storage import StorageSettings
from lamindb_setup.core.upath import S3Path, UPath


def test_endpoint_url(monkeypatch):
    # test passing endpoint_url in the path string
    ssettings = StorageSettings("s3://bucket/key?endpoint_url=http://localhost:8000/s3")
    assert (
        ssettings.root_as_str == "s3://bucket/key?endpoint_url=http://localhost:8000/s3"
    )
    assert ssettings.root.as_posix() == "s3://bucket/key"
    assert ssettings._root_init.as_posix() == "s3://bucket/key"
    assert ssettings.root.storage_options["endpoint_url"] == "http://localhost:8000/s3"
    assert isinstance(ssettings.root, S3Path)
    assert ssettings.type == "s3"
    # test passing endpoint_url in storage_options
    test_root = UPath("s3://bucket/", endpoint_url="http://localhost:8000/s3")
    ssettings = StorageSettings(test_root)
    assert ssettings.root_as_str == "s3://bucket?endpoint_url=http://localhost:8000/s3"
    assert ssettings.root.as_posix() == "s3://bucket/"
    assert ssettings._root_init.as_posix() == "s3://bucket/"
    assert ssettings.root.storage_options["endpoint_url"] == "http://localhost:8000/s3"
    assert isinstance(ssettings.root, S3Path)
    assert ssettings.type == "s3"
    # a trusted endpoint (here localhost) keeps the user's own credentials
    assert "anon" not in ssettings.root.storage_options
    # any other endpoint gets no credentials unless the user trusts it
    untrusted = "s3://bucket/key?endpoint_url=http://minio.example.com:9000"
    assert StorageSettings(untrusted).root.storage_options["anon"]
    # the root's query cannot opt back into the user's credentials
    for query in ("&profile=default", "&anon=false"):
        assert StorageSettings(untrusted + query).root.storage_options["anon"] is True
    # a caller-supplied session is kept, so the endpoint is not forced anonymous
    supplied_session = object()
    with_session = UPath(untrusted, session=supplied_session)
    root = StorageSettings(with_session).root
    assert "anon" not in root.storage_options
    assert root.storage_options["session"] is supplied_session
    # S3 itself is trusted, other hosts under amazonaws.com are not
    for host, trusted in [
        ("s3.amazonaws.com", True),
        ("s3.eu-central-1.amazonaws.com", True),
        ("bucket.s3-us-west-2.amazonaws.com", True),
        ("s3-fips.dualstack.us-gov-west-1.amazonaws.com", True),
        ("s3.cn-north-1.amazonaws.com.cn", True),
        ("ec2-1-2-3-4.compute-1.amazonaws.com", False),
        ("abc.execute-api.us-east-1.amazonaws.com", False),
        ("s3-x-123.us-east-1.elb.amazonaws.com", False),
    ]:
        root = StorageSettings(f"s3://bucket?endpoint_url=https://{host}").root
        assert ("anon" not in root.storage_options) is trusted, host
    monkeypatch.setenv("LAMIN_S3_TRUSTED_ENDPOINTS", "minio.example.com:9000")
    assert "anon" not in StorageSettings(untrusted).root.storage_options


def test_get_storage_region_withholds_ambient_credentials(monkeypatch):
    from lamindb_setup.core.upath import get_storage_region

    seen = {}

    class _RegionPath:
        def __init__(self, options):
            self.storage_options = options
            self.fs = self

        @staticmethod
        def call_s3(method, Bucket):
            return {
                "ResponseMetadata": {
                    "HTTPHeaders": {"x-amz-bucket-region": "eu-west-1"}
                }
            }

    def fake_inject(self, path, managed_session=None, extra_parameters=None):
        seen["options"] = path.storage_options
        return _RegionPath(path.storage_options)

    monkeypatch.setattr(
        "lamindb_setup.core._aws_options.AWSOptionsManager._path_inject_options",
        fake_inject,
    )
    endpoint = "http://minio.example.com:9000"
    assert (
        get_storage_region(UPath("s3://bucket/key", endpoint_url=endpoint))
        == "eu-west-1"
    )
    assert seen["options"]["anon"] is True

    supplied_session = object()
    assert (
        get_storage_region(
            UPath(
                "s3://bucket/key",
                endpoint_url=endpoint,
                session=supplied_session,
            )
        )
        == "eu-west-1"
    )
    assert "anon" not in seen["options"]
    assert seen["options"]["session"] is supplied_session


def test_get_default_bucket_for_instance():
    lamindata_id = UUID("037ba1e0-8d80-4f91-a902-75a47735076a")

    # test incorrect region
    with pytest.raises(ValueError) as e:
        get_default_bucket_for_instance(None, region="wrong_region")
    assert "region has to be one of" in str(e)

    assert get_default_bucket_for_instance(lamindata_id) == "s3://lamin-us-east-1"

    logout()

    assert get_default_bucket_for_instance(lamindata_id) == "s3://lamin-us-east-1"

    login("testuser1")
