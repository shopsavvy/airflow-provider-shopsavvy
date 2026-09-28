"""
ShopSavvyOffersOperator — fetch current offers for a product.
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


class ShopSavvyOffersOperator(BaseOperator):
    """
    Retrieve current offers for a product from ShopSavvy.

    Results are pushed to XCom under the key ``offers`` by default.
    Optionally, results can be written to a local file or S3 in JSON or CSV
    format.

    :param identifier: Product identifier — barcode (UPC/EAN/ISBN), Amazon ASIN,
        product URL, model number, or product name.
    :param retailer: Filter results to a single retailer domain
        (e.g. ``"amazon.com"``).
    :param output_path: Optional filesystem or S3 path for output.
    :param output_format: ``"json"`` (default) or ``"csv"``.
    :param aws_conn_id: Airflow connection ID for S3 writes (default: ``aws_default``).
    :param push_to_xcom: Push results to XCom (default: ``True``).
    :param conn_id: ShopSavvy Airflow connection ID (default: ``shopsavvy_default``).
    """

    template_fields = ("identifier", "output_path")
    ui_color = "#e8f5e9"

    def __init__(
        self,
        *,
        identifier: str,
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
        self.retailer = retailer
        self.output_path = output_path
        self.output_format = output_format.lower()
        self.aws_conn_id = aws_conn_id
        self.push_to_xcom = push_to_xcom
        self.conn_id = conn_id

    def execute(self, context: Dict[str, Any]) -> Any:
        hook = ShopSavvyHook(conn_id=self.conn_id)
        self.log.info("Fetching offers for identifier: %r", self.identifier)

        response = hook.get_current_offers(
            identifier=self.identifier,
            retailer=self.retailer,
        )

        offers = self._extract_offers(response)
        self.log.info("Retrieved %d offer(s).", len(offers))

        if self.output_path:
            self._write_output(offers)

        if self.push_to_xcom:
            context["ti"].xcom_push(key="offers", value=response)

        return response

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _extract_offers(self, response: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Flatten offers out of the (potentially nested) response."""
        data = response.get("data", [])
        if isinstance(data, list):
            offers: List[Dict[str, Any]] = []
            for item in data:
                item_offers = item.get("offers", [])
                if isinstance(item_offers, list):
                    offers.extend(item_offers)
            return offers
        return []

    def _write_output(self, offers: List[Dict[str, Any]]) -> None:
        if self.output_path.startswith("s3://"):
            self._write_s3(offers)
        else:
            self._write_local(offers)

    def _write_local(self, offers: List[Dict[str, Any]]) -> None:
        os.makedirs(os.path.dirname(self.output_path) or ".", exist_ok=True)
        with open(self.output_path, "w", encoding="utf-8", newline="") as fh:
            if self.output_format == "csv":
                fh.write(self._to_csv(offers))
            else:
                json.dump(offers, fh, indent=2, default=str)
        self.log.info("Offers written to %s", self.output_path)

    def _write_s3(self, offers: List[Dict[str, Any]]) -> None:
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook  # type: ignore

        path = self.output_path[len("s3://"):]
        bucket, _, key = path.partition("/")

        content = (
            self._to_csv(offers)
            if self.output_format == "csv"
            else json.dumps(offers, indent=2, default=str)
        )

        S3Hook(aws_conn_id=self.aws_conn_id).load_string(
            string_data=content,
            key=key,
            bucket_name=bucket,
            replace=True,
        )
        self.log.info("Offers uploaded to %s", self.output_path)

    @staticmethod
    def _to_csv(offers: List[Dict[str, Any]]) -> str:
        if not offers:
            return ""
        buf = io.StringIO()
        fields = list(offers[0].keys())
        writer = csv.DictWriter(buf, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(offers)
        return buf.getvalue()
