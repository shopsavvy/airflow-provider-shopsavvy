"""
Example DAG: Daily Price ETL

Runs once a day.  For each product in PRODUCTS_TO_TRACK it:
  1. Fetches current offers and writes them as JSON.
  2. Pulls the prior 30 days of price history and writes it as CSV.

Results land in /tmp/shopsavvy/{{ ds }}/ by default — swap in an S3
path (``s3://my-bucket/shopsavvy/{{ ds }}/``) or any other storage by
changing OUTPUT_DIR.

Prerequisites
-------------
- Airflow connection named ``shopsavvy_default`` with your API key set
  as the *password*.  See the README for connection setup instructions.
- ``airflow-provider-shopsavvy`` installed in your Airflow environment.
"""

from datetime import datetime, timedelta

try:  # Airflow 3: public Task SDK location
    from airflow.sdk import dag, task
except ImportError:  # Airflow 2.x
    from airflow.decorators import dag, task

from shopsavvy_provider.operators.offers import ShopSavvyOffersOperator
from shopsavvy_provider.operators.price_history import ShopSavvyPriceHistoryOperator

# ---------------------------------------------------------------------------
# Configuration — edit these to match your use case
# ---------------------------------------------------------------------------

OUTPUT_DIR = "/tmp/shopsavvy/{{ ds }}"

# Each entry is an (identifier, friendly_name) pair.
# Identifiers can be barcodes, ASINs, URLs, model numbers, or product names.
PRODUCTS_TO_TRACK = [
    ("B0CHBNXN1G", "sony_wh1000xm5"),
    ("B09XS7JWHH", "apple_airpods_pro"),
    ("0194252716311", "iphone_15_pro"),
]

# ---------------------------------------------------------------------------
# Default task arguments
# ---------------------------------------------------------------------------

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


@dag(
    dag_id="shopsavvy_daily_price_etl",
    description="Fetch current offers and 30-day price history for tracked products.",
    schedule="@daily",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["shopsavvy", "price-data", "etl"],
)
def daily_price_etl():
    """
    Runs current-offer and price-history tasks in parallel for each tracked
    product, then collects a summary of everything that ran.
    """

    all_offer_tasks = []
    all_history_tasks = []

    for identifier, name in PRODUCTS_TO_TRACK:
        # Fetch current offers -------------------------------------------------
        offers_task = ShopSavvyOffersOperator(
            task_id=f"offers_{name}",
            identifier=identifier,
            output_path=f"{OUTPUT_DIR}/offers_{name}.json",
            output_format="json",
            push_to_xcom=True,
        )
        all_offer_tasks.append(offers_task)

        # Fetch 30-day price history -------------------------------------------
        history_task = ShopSavvyPriceHistoryOperator(
            task_id=f"history_{name}",
            identifier=identifier,
            # Airflow template macros: yesterday back 30 days → yesterday
            start="{{ macros.ds_add(ds, -30) }}",
            end="{{ ds }}",
            output_path=f"{OUTPUT_DIR}/history_{name}.csv",
            output_format="csv",
            push_to_xcom=True,
        )
        all_history_tasks.append(history_task)

    @task
    def summarize(**context):
        ti = context["ti"]
        lines = []
        for identifier, name in PRODUCTS_TO_TRACK:
            offers_response = ti.xcom_pull(task_ids=f"offers_{name}", key="offers")
            history_response = ti.xcom_pull(task_ids=f"history_{name}", key="price_history")

            offer_count = 0
            if offers_response:
                for item in offers_response.get("data", []):
                    offer_count += len(item.get("offers", []))

            history_count = 0
            if history_response:
                for product in history_response.get("data", []):
                    for offer in product.get("offers", []):
                        history_count += len(offer.get("history") or [])

            lines.append(
                f"  {name}: {offer_count} offer(s), {history_count} history point(s)"
            )

        print("Daily price ETL complete:\n" + "\n".join(lines))

    summary = summarize()

    # All offer and history tasks run in parallel; summary waits for all.
    for t in all_offer_tasks + all_history_tasks:
        t >> summary


daily_price_etl()
