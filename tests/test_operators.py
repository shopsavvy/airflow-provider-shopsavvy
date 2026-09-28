"""
Operator and sensor behaviour against the real Data API response shapes,
plus DAG-level checks (templating + serialization) with the installed Airflow.

The ShopSavvy HTTP call is replaced by a fake hook method returning a payload
shaped exactly like the live endpoints; everything else is real Airflow.
"""

import csv
import io
import json
from datetime import datetime
from unittest.mock import MagicMock, patch

import pytest

from airflow import DAG

from shopsavvy_provider.hooks.shopsavvy import ShopSavvyHook
from shopsavvy_provider.operators.offers import ShopSavvyOffersOperator
from shopsavvy_provider.operators.price_history import ShopSavvyPriceHistoryOperator
from shopsavvy_provider.operators.search import ShopSavvySearchOperator
from shopsavvy_provider.sensors.price import ShopSavvyPriceSensor

from tests.airflow_compat import serialize_dag

# GET /v1/products/offers — data is a list of products with nested offers.
OFFERS_RESPONSE = {
    "success": True,
    "data": [
        {
            "title": "Sony WH-1000XM5",
            "shopsavvy": "p1",
            "offers": [
                {"id": "o1", "retailer": "Amazon", "price": 278.0, "currency": "USD", "URL": "https://a"},
                {"id": "o2", "retailer": "Best Buy", "price": 299.99, "currency": "USD", "URL": "https://b"},
                {"id": "o3", "retailer": "eBay", "price": None, "currency": "USD", "URL": "https://c"},
            ],
        }
    ],
}

# GET /v1/products/offers/history — same nesting, each offer carries history[].
HISTORY_RESPONSE = {
    "success": True,
    "data": [
        {
            "title": "Sony WH-1000XM5",
            "shopsavvy": "p1",
            "offers": [
                {
                    "id": "o1",
                    "retailer": "Amazon",
                    "price": 278.0,
                    "history": [
                        {"timestamp": "2026-09-01T00:00:00.000Z", "price": 299.0, "availability": "in", "currency": "USD"},
                        {"timestamp": "2026-09-10T00:00:00.000Z", "price": 278.0, "availability": "in", "currency": "USD"},
                    ],
                },
                {
                    "id": "o2",
                    "retailer": "Best Buy",
                    "price": 299.99,
                    "history": [
                        {"timestamp": "2026-09-05T00:00:00.000Z", "price": 299.99, "availability": "in", "currency": "USD"},
                    ],
                },
            ],
        }
    ],
}


def _context():
    ti = MagicMock()
    return {"ti": ti}


# ---------------------------------------------------------------------------
# DAG-level: templating and serialization
# ---------------------------------------------------------------------------

def _dag_with_all_components():
    with DAG("shopsavvy_test_dag", start_date=datetime(2024, 1, 1), schedule=None) as dag:
        ShopSavvySearchOperator(task_id="search", query="headphones")
        ShopSavvyOffersOperator(task_id="offers", identifier="B0CHBNXN1G")
        ShopSavvyPriceHistoryOperator(
            task_id="history",
            identifier="B0CHBNXN1G",
            start="{{ macros.ds_add(ds, -30) }}",
            end="{{ ds }}",
        )
        ShopSavvyPriceSensor(task_id="sensor", identifier="B0CHBNXN1G", target_price=250.0)
    return dag


def test_dag_with_every_component_serializes():
    dag = _dag_with_all_components()
    serialize_dag(dag)


def test_history_operator_leaves_task_start_date_alone():
    dag = _dag_with_all_components()
    task = dag.get_task("history")
    assert task.start == "{{ macros.ds_add(ds, -30) }}"
    assert task.end == "{{ ds }}"
    # BaseOperator's own scheduling start_date stays a datetime (inherited from the DAG).
    assert not isinstance(task.start_date, str)


def test_history_template_fields_are_operator_fields():
    assert set(ShopSavvyPriceHistoryOperator.template_fields) == {"identifier", "start", "end", "output_path"}


# ---------------------------------------------------------------------------
# Price history operator
# ---------------------------------------------------------------------------

def test_history_operator_passes_range_and_flattens_nested_history(tmp_path):
    out = tmp_path / "history.csv"
    op = ShopSavvyPriceHistoryOperator(
        task_id="h", identifier="B0CHBNXN1G", start="2026-09-01", end="2026-09-10",
        output_path=str(out), output_format="csv",
    )
    ctx = _context()
    with patch.object(ShopSavvyHook, "get_price_history", return_value=HISTORY_RESPONSE) as fake:
        result = op.execute(ctx)
    fake.assert_called_once_with(
        identifier="B0CHBNXN1G", start_date="2026-09-01", end_date="2026-09-10", retailer=None,
    )
    assert result is HISTORY_RESPONSE
    ctx["ti"].xcom_push.assert_called_once_with(key="price_history", value=HISTORY_RESPONSE)

    rows = list(csv.DictReader(io.StringIO(out.read_text())))
    assert len(rows) == 3
    assert list(rows[0].keys()) == list(ShopSavvyPriceHistoryOperator.OUTPUT_FIELDS)
    assert rows[1]["retailer"] == "Amazon"
    assert rows[1]["timestamp"] == "2026-09-10T00:00:00.000Z"
    assert rows[1]["price"] == "278.0"
    assert rows[2]["retailer"] == "Best Buy"
    assert rows[2]["product"] == "p1"


def test_history_operator_json_output(tmp_path):
    out = tmp_path / "history.json"
    op = ShopSavvyPriceHistoryOperator(
        task_id="h", identifier="x", start="2026-09-01", end="2026-09-10", output_path=str(out),
    )
    with patch.object(ShopSavvyHook, "get_price_history", return_value=HISTORY_RESPONSE):
        op.execute(_context())
    entries = json.loads(out.read_text())
    assert [e["price"] for e in entries] == [299.0, 278.0, 299.99]


# ---------------------------------------------------------------------------
# Offers operator
# ---------------------------------------------------------------------------

def test_offers_operator_flattens_nested_offers(tmp_path):
    out = tmp_path / "offers.csv"
    op = ShopSavvyOffersOperator(
        task_id="o", identifier="B0CHBNXN1G", retailer="amazon.com",
        output_path=str(out), output_format="csv",
    )
    ctx = _context()
    with patch.object(ShopSavvyHook, "get_current_offers", return_value=OFFERS_RESPONSE) as fake:
        op.execute(ctx)
    fake.assert_called_once_with(identifier="B0CHBNXN1G", retailer="amazon.com")
    rows = list(csv.DictReader(io.StringIO(out.read_text())))
    assert [r["retailer"] for r in rows] == ["Amazon", "Best Buy", "eBay"]
    ctx["ti"].xcom_push.assert_called_once_with(key="offers", value=OFFERS_RESPONSE)


# ---------------------------------------------------------------------------
# Search operator
# ---------------------------------------------------------------------------

def test_search_operator_writes_json(tmp_path):
    out = tmp_path / "search.json"
    payload = {"success": True, "data": [{"title": "Sony WH-1000XM5"}], "pagination": {"total": 1}}
    op = ShopSavvySearchOperator(task_id="s", query="sony", limit=5, output_path=str(out))
    ctx = _context()
    with patch.object(ShopSavvyHook, "search_products", return_value=payload) as fake:
        op.execute(ctx)
    fake.assert_called_once_with(query="sony", limit=5, offset=0)
    assert json.loads(out.read_text()) == payload
    ctx["ti"].xcom_push.assert_called_once_with(key="search_results", value=payload)


# ---------------------------------------------------------------------------
# Price sensor
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "target,fires,matching",
    [(280.0, True, ["Amazon"]), (300.0, True, ["Amazon", "Best Buy"]), (250.0, False, [])],
)
def test_price_sensor_threshold(target, fires, matching):
    sensor = ShopSavvyPriceSensor(task_id="p", identifier="x", target_price=target)
    ctx = _context()
    with patch.object(ShopSavvyHook, "get_current_offers", return_value=OFFERS_RESPONSE):
        assert sensor.poke(ctx) is fires
    if fires:
        pushed = ctx["ti"].xcom_push.call_args.kwargs["value"]
        assert [o["retailer"] for o in pushed] == matching
    else:
        ctx["ti"].xcom_push.assert_not_called()
