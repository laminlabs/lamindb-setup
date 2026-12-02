from lamindb_setup._connect_instance import _connect_cli
from laminprofiler import laminprofiler

# `_connect_cli` persists settings without connecting Django.
INSTANCE = "laminlabs/lamindb-benchmarks"


@laminprofiler("eGR5Z01VCAn6VQGq", fail_seconds=2.0)
def profile_connect_cli(benchmark):
    """Time persisting instance settings with `_connect_cli`."""

    def connect():
        _connect_cli(INSTANCE)

    benchmark.pedantic(connect, rounds=1, iterations=1, warmup_rounds=1)
