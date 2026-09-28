"""
ShopSavvyPriceHistoryOperator — pull price history for a date range.
"""

import csv
import io
import json
import os
from typing import Any, Dict, List, Optional

try:  # Airflow 3: public Task SDK location
    from airflow.sdk import BaseOperator
except ImportError:  # Airflow 2.x
    from airflow.models import BaseOperator

from shopsavvy_provider.hooks.shopsavvy import ShopSavvyHook


class ShopSavvyPriceHistoryOperator(BaseOperator):
    """
    Pull price history for a product over a specified date range.

    Results are pushed to XCom under the key ``price_history`` by default.
    Optionally, the data can be written to a local file or S3 in JSON or CSV.

    Dates support Airflow template macros such as ``{{ ds }}`` and
    ``{{ macros.ds_add(ds, -30) }}``.

    :param identifier: Product identifier — barcode, ASIN, URL, model number,
        or product name.
    :param start: Start of the date range in ``YYYY-MM-DD`` format (inclusive).
    :param end: End of the date range in ``YYYY-MM-DD`` format (inclusive, no
        later than today; the range may span at most 366 days).

    ``start``/``end`` are deliberately not named ``start_date``/``end_date``:
    those are ``BaseOperator`` scheduling arguments (datetimes), and shadowing
    them with template strings makes the DAG unserializable.
    :param retailer: Optionally filter to a single retailer domain.
    :param output_path: Optional filesystem or S3 path for output.
    :param output_format: ``"json"`` (default) or ``"csv"``.
    :param aws_conn_id: Airflow connection ID for S3 writes (default: ``aws_default``).
    :param push_to_xcom: Push results to XCom (default: ``True``).
    :param conn_id: ShopSavvy Airflow connection ID (default: ``shopsavvy_default``).
    """

    template_fields = ("identifier", "start", "end", "output_path")

    # Stable CSV/JSON columns, one row per price observation.
    OUTPUT_FIELDS = (
        "identifier",
        "product",
        "title",
        "retailer",
        "offer_id",
        "timestamp",
        "price",
        "currency",
        "availability",
    )
    ui_color = "#fff3e0"

    def __init__(
        self,
        *,
        identifier: str,
        start: str,
        end: str,
        retailer: Optional[str] = None,
        output_path: Optional[str] = None,
        output_format: str = "json",
        aws_conn_id: str = "aws_default",
        push_to_xcom: bool = True,
        conn_id: str = ShopSavvyHook.default_conn_name,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.identifier = identifier
        self.start = start
        self.end = end
        self.retailer = retailer
        self.output_path = output_path
        self.output_format = output_format.lower()
        self.aws_conn_id = aws_conn_id
        self.push_to_xcom = push_to_xcom
        self.conn_id = conn_id

    def execute(self, context: Dict[str, Any]) -> Any:
        hook = ShopSavvyHook(conn_id=self.conn_id)
        self.log.info(
            "Fetching price history for %r from %s to %s",
            self.identifier,
            self.start,
            self.end,
        )

        response = hook.get_price_history(
            identifier=self.identifier,
            start_date=self.start,
            end_date=self.end,
            retailer=self.retailer,
        )

        history_entries = self._extract_history(response)
        self.log.info("Retrieved %d history entry/entries.", len(history_entries))

        if self.output_path:
            self._write_output(history_entries)

        if self.push_to_xcom:
            context["ti"].xcom_push(key="price_history", value=response)

        return response

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _extract_history(self, response: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Flatten ``data[].offers[].history[]`` into one row per observation."""
        data = response.get("data", [])
        if not isinstance(data, list):
            return []
        entries: List[Dict[str, Any]] = []
        for product in data:
            for offer in product.get("offers") or []:
                for point in offer.get("history") or []:
                    entries.append(
                        {
                            "identifier": self.identifier,
                            "product": product.get("shopsavvy"),
                            "title": product.get("title"),
                            "retailer": offer.get("retailer"),
                            "offer_id": offer.get("id"),
                            "timestamp": point.get("timestamp"),
                            "price": point.get("price"),
                            "currency": point.get("currency"),
                            "availability": point.get("availability"),
                        }
                    )
        return entries

    def _write_output(self, entries: List[Dict[str, Any]]) -> None:
        if self.output_path.startswith("s3://"):
            self._write_s3(entries)
        else:
            self._write_local(entries)

    def _write_local(self, entries: List[Dict[str, Any]]) -> None:
        os.makedirs(os.path.dirname(self.output_path) or ".", exist_ok=True)
        with open(self.output_path, "w", encoding="utf-8", newline="") as fh:
            if self.output_format == "csv":
                fh.write(self._to_csv(entries))
            else:
                json.dump(entries, fh, indent=2, default=str)
        self.log.info("Price history written to %s", self.output_path)

    def _write_s3(self, entries: List[Dict[str, Any]]) -> None:
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook  # type: ignore

        path = self.output_path[len("s3://"):]
        bucket, _, key = path.partition("/")

        content = (
            self._to_csv(entries)
            if self.output_format == "csv"
            else json.dumps(entries, indent=2, default=str)
        )

        S3Hook(aws_conn_id=self.aws_conn_id).load_string(
            string_data=content,
            key=key,
            bucket_name=bucket,
            replace=True,
        )
        self.log.info("Price history uploaded to %s", self.output_path)

    @classmethod
    def _to_csv(cls, entries: List[Dict[str, Any]]) -> str:
        if not entries:
            return ""
        buf = io.StringIO()
        writer = csv.DictWriter(buf, fieldnames=cls.OUTPUT_FIELDS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(entries)
        return buf.getvalue()
