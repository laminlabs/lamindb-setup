from laminprofiler import laminprofiler


@laminprofiler("AWezTW9LdLLjOk0n", fail_seconds=0.4)
def profile_print_lamindb_setup_settings(benchmark):
    """Time importing settings and printing them."""

    def show():
        from lamindb_setup import settings

        print(settings)

    benchmark.pedantic(show, rounds=1, iterations=1, warmup_rounds=1)
