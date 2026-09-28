"""
Example DAG: Product Price Monitor

Polls ShopSavvy every hour for a target product.  When the price drops to
or below ``TARGET_PRICE``, the DAG:
  1. Captures the matching offers via the sensor's XCom output.
  2. Sends a Slack alert (requires ``apache-airflow-providers-slack``).
  3. Writes a JSON snapshot of the qualifying offers.

The DAG uses ``mode="reschedule"`` on the sensor so it does not hold a
worker slot between pokes.

Prerequisites
-------------
- Airflow connection ``shopsavvy_default`` — ShopSavvy API key as *password*.
- Airflow connection ``slack_default`` — Slack webhook URL as *password*
  (or swap the Slack task for your preferred notification method).
- ``airflow-provider-shopsavvy`` installed in your Airflow environment.
"""

import json
import os
from datetime import datetime, timedelta

try:  # Airflow 3: public Task SDK location
    from airflow.sdk import dag, task
except ImportError:  # Airflow 2.x
    from airflow.decorators import dag, task

from shopsavvy_provider.sensors.price import ShopSavvyPriceSensor

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

# The product to watch — any identifier accepted by ShopSavvy
PRODUCT_IDENTIFIER = "B0CHBNXN1G"  # Sony WH-1000XM5

# Fire the alert when ANY offer's price drops to or below this value
TARGET_PRICE = 249.99

# Only check a specific retailer (set to None to watch all retailers)
WATCH_RETAILER = "amazon.com"

# Where to write a snapshot when the price drops
ALERT_OUTPUT_PATH = "/tmp/shopsavvy/price_alerts/{{ ds }}_{{ ts_nodash }}.json"

# Slack channel for the alert (requires apache-airflow-providers-slack)
SLACK_CHANNEL = "#price-alerts"

# ---------------------------------------------------------------------------

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "email_on_failure": False,
}


@dag(
    dag_id="shopsavvy_product_price_monitor",
    description=(
        "Hourly price sensor for a target product — triggers a Slack alert "
        "and saves a JSON snapshot when the price drops below the threshold."
    ),
    schedule="@hourly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["shopsavvy", "price-monitor", "alert"],
)
def product_price_monitor():
    """
    wait_for_price_drop  →  save_snapshot  →  send_slack_alert
    """

    # 1. Sensor: block until price drops ----------------------------------------
    wait_for_price_drop = ShopSavvyPriceSensor(
        task_id="wait_for_price_drop",
        identifier=PRODUCT_IDENTIFIER,
        target_price=TARGET_PRICE,
        retailer=WATCH_RETAILER,
        poke_interval=3600,                 # re-check every hour
        timeout=60 * 60 * 24 * 7,          # give up after 7 days
        mode="reschedule",                  # don't hold a worker slot
        soft_fail=False,
    )

    # 2. Snapshot the qualifying offers to disk ----------------------------------
    @task
    def save_snapshot(**context):
        ti = context["ti"]
        matching_offers = ti.xcom_pull(
            task_ids="wait_for_price_drop", key="matching_offers"
        )
        if not matching_offers:
            print("No matching offers found in XCom — skipping snapshot.")
            return

        output_path = context["templates_dict"]["output_path"]
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        with open(output_path, "w", encoding="utf-8") as fh:
            json.dump(
                {
                    "identifier": PRODUCT_IDENTIFIER,
                    "target_price": TARGET_PRICE,
                    "triggered_at": context["ts"],
                    "matching_offers": matching_offers,
                },
                fh,
                indent=2,
                default=str,
            )
        print(f"Snapshot written to {output_path}")

    snapshot_task = save_snapshot(
        templates_dict={"output_path": ALERT_OUTPUT_PATH}
    )

    # 3. Send Slack alert --------------------------------------------------------
    @task
    def send_slack_alert(**context):
        """
        Send a Slack message via the Slack provider's WebhookOperator pattern.
        Requires ``apache-airflow-providers-slack`` and a ``slack_default``
        connection whose *password* is a Slack Incoming Webhook URL.
        """
        try:
            from airflow.providers.slack.hooks.slack_webhook import (  # type: ignore
                SlackWebhookHook,
            )
        except ImportError:
            print(
                "apache-airflow-providers-slack is not installed. "
                "Skipping Slack notification."
            )
            return

        ti = context["ti"]
        matching_offers = ti.xcom_pull(
            task_ids="wait_for_price_drop", key="matching_offers"
        )
        if not matching_offers:
            print("No matching offers in XCom — skipping Slack alert.")
            return

        lowest = min(
            o.get("price", float("inf"))
            for o in matching_offers
            if isinstance(o.get("price"), (int, float))
        )
        retailers = ", ".join(
            {o.get("retailer", "unknown") for o in matching_offers}
        )

        message = (
            f":rotating_light: *Price alert!* "
            f"`{PRODUCT_IDENTIFIER}` is now *${lowest:.2f}* at {retailers} "
            f"(target: ${TARGET_PRICE:.2f})."
        )

        hook = SlackWebhookHook(slack_webhook_conn_id="slack_default")
        hook.send(text=message, channel=SLACK_CHANNEL)
        print(f"Slack alert sent: {message}")

    alert_task = send_slack_alert()

    # Task dependencies ---------------------------------------------------------
    wait_for_price_drop >> snapshot_task >> alert_task


product_price_monitor()
