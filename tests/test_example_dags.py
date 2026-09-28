"""The bundled example DAGs import cleanly and serialize (what the scheduler requires)."""

import os

import shopsavvy_provider

from tests.airflow_compat import load_dagbag, serialize_dag

EXAMPLE_DAGS = os.path.join(os.path.dirname(shopsavvy_provider.__file__), "example_dags")


def test_example_dags_load_and_serialize():
    bag = load_dagbag(EXAMPLE_DAGS)
    assert bag.import_errors == {}
    assert set(bag.dag_ids) == {"shopsavvy_daily_price_etl", "shopsavvy_product_price_monitor"}
    for dag in bag.dags.values():
        serialize_dag(dag)
