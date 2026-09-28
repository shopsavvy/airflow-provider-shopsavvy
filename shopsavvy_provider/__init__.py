"""
Apache Airflow provider for ShopSavvy

Provides hooks, operators, and sensors for integrating ShopSavvy price
data into Airflow DAGs — enabling scheduled price ETL pipelines, data
warehouse population, and price change alerting.
"""

__version__ = "1.0.0"


def get_provider_info():
    """Return provider metadata for Airflow auto-discovery.

    Exposed through the ``apache_airflow_provider`` entry point. The shape must
    validate against Airflow's ``provider_info.schema.json``: ``operators``,
    ``sensors`` and ``hooks`` are lists of ``{integration-name, python-modules}``
    objects (module paths, not class paths). Airflow 3 validates this on
    ``import airflow``, so a malformed dict breaks the whole installation.
    """
    return {
        "package-name": "airflow-provider-shopsavvy",
        "name": "ShopSavvy",
        "description": (
            "Apache Airflow provider for ShopSavvy price data ETL. "
            "Includes hooks, operators, and sensors for product lookups, "
            "offer tracking, price history, and price drop alerting."
        ),
        "versions": [__version__],
        "integrations": [
            {
                "integration-name": "ShopSavvy",
                "external-doc-url": "https://shopsavvy.com/integrations/airflow",
                "tags": ["service"],
            }
        ],
        "hooks": [
            {
                "integration-name": "ShopSavvy",
                "python-modules": ["shopsavvy_provider.hooks.shopsavvy"],
            }
        ],
        "operators": [
            {
                "integration-name": "ShopSavvy",
                "python-modules": [
                    "shopsavvy_provider.operators.search",
                    "shopsavvy_provider.operators.offers",
                    "shopsavvy_provider.operators.price_history",
                ],
            }
        ],
        "sensors": [
            {
                "integration-name": "ShopSavvy",
                "python-modules": ["shopsavvy_provider.sensors.price"],
            }
        ],
        "connection-types": [
            {
                "connection-type": "shopsavvy",
                "hook-class-name": "shopsavvy_provider.hooks.shopsavvy.ShopSavvyHook",
                "hook-name": "ShopSavvy",
            }
        ],
    }
