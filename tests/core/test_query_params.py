from types import SimpleNamespace

import pytest
from lamindb_setup.core.django import inline_excess_params_wrapper


@pytest.mark.parametrize("n_params, inlined", [(65535, False), (65536, True)])
def test_queries_over_the_postgres_parameter_limit_are_inlined(n_params, inlined):
    ops = SimpleNamespace(compose_sql=lambda sql, params: f"{sql} with values")
    context = {"connection": SimpleNamespace(ops=ops)}
    params = tuple(range(n_params))

    def execute(sql, params, many, context):
        return sql, params

    assert inline_excess_params_wrapper(execute, "query", params, False, context) == (
        ("query with values", None) if inlined else ("query", params)
    )
