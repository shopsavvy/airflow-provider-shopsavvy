"""
ShopSavvySearchOperator — search products and push results to XCom or a file.
"""

import json
import os
from typing import Any, Dict, Optional

try:  # Airflow 3: public Task SDK location
    from airflow.sdk import BaseOperator
except ImportError:  # Airflow 2.x
    from airflow.models import BaseOperator

from shopsavvy_provider.hooks.shopsavvy import ShopSavvyHook


class ShopSavvySearchOperator(BaseOperator):
    """
    Search ShopSavvy for products matching a query.

    Results are pushed to XCom under the key ``search_results`` by default.
    Optionally, the raw JSON response can also be written to a local file
    or uploaded to S3 (when ``output_path`` starts with ``s3://``).

    :param query: Product search query (e.g. ``"sony headphones"``).
    :param limit: Maximum number of results (default: 20, max: 100).
    :param offset: Pagination offset (default: 0).
    :param output_path: Optional filesystem or S3 path to write results JSON.
        - Local path: ``/data/output/search.json``
        - S3 path:    ``s3://my-bucket/prefix/search.json``
          (requires ``apache-airflow-providers-amazon`` and a configured
          ``aws_conn_id``).
    :param aws_conn_id: Airflow connection ID for S3 writes (default: ``aws_default``).
    :param push_to_xcom: Push results to XCom (default: ``True``).
    :param conn_id: ShopSavvy Airflow connection ID (default: ``shopsavvy_default``).
    """

    template_fields = ("query", "output_path")
    ui_color = "#f0f4ff"

    def __init__(
        self,
        *,
        query: str,
        limit: int = 20,
        offset: int = 0,
        output_path: Optional[str] = None,
        aws_conn_id: str = "aws_default",
        push_to_xcom: bool = True,
        conn_id: str = ShopSavvyHook.default_conn_name,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.query = query
        self.limit = limit
        self.offset = offset
        self.output_path = output_path
        self.aws_conn_id = aws_conn_id
        self.push_to_xcom = push_to_xcom
        self.conn_id = conn_id

    def execute(self, context: Dict[str, Any]) -> Any:
        hook = ShopSavvyHook(conn_id=self.conn_id)
        self.log.info("Searching ShopSavvy for: %r (limit=%d)", self.query, self.limit)

        response = hook.search_products(
            query=self.query,
            limit=self.limit,
            offset=self.offset,
        )

        products = response.get("data", response)
        result_count = len(products) if isinstance(products, list) else "unknown"
        self.log.info("Search returned %s result(s).", result_count)

        if self.output_path:
            self._write_output(response)

        if self.push_to_xcom:
            context["ti"].xcom_push(key="search_results", value=response)

        return response

    def _write_output(self, data: Any) -> None:
        """Write JSON output to a local path or S3."""
        if self.output_path.startswith("s3://"):
            self._write_s3(data)
        else:
            self._write_local(data)

    def _write_local(self, data: Any) -> None:
        os.makedirs(os.path.dirname(self.output_path) or ".", exist_ok=True)
        with open(self.output_path, "w", encoding="utf-8") as fh:
            json.dump(data, fh, indent=2, default=str)
        self.log.info("Search results written to %s", self.output_path)

    def _write_s3(self, data: Any) -> None:
        # Import lazily so the operator works without the Amazon provider
        # installed, as long as the user never passes an S3 path.
        from airflow.providers.amazon.aws.hooks.s3 import S3Hook  # type: ignore

        path = self.output_path[len("s3://"):]
        bucket, _, key = path.partition("/")

        s3 = S3Hook(aws_conn_id=self.aws_conn_id)
        s3.load_string(
            string_data=json.dumps(data, indent=2, default=str),
            key=key,
            bucket_name=bucket,
            replace=True,
        )
        self.log.info("Search results uploaded to %s", self.output_path)
