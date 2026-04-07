"""
Apache Airflow provider for ShopSavvy

Provides hooks, operators, and sensors for integrating ShopSavvy price
data into Airflow DAGs — enabling scheduled price ETL pipelines, data
warehouse population, and price change alerting.
"""

__version__ = "1.0.0"


def get_provider_info():
    """Return provider metadata for Airflow auto-discovery."""
    return {
        "package-name": "airflow-provider-shopsavvy",
        "name": "ShopSavvy",
        "description": (
            "Apache Airflow provider for ShopSavvy price data ETL. "
            "Includes hooks, operators, and sensors for product lookups, "
            "offer tracking, price history, and price drop alerting."
        ),
        "versions": [__version__],
        "connection-types": [
            {
                "connection-type": "shopsavvy",
                "hook-class-name": "shopsavvy_provider.hooks.shopsavvy.ShopSavvyHook",
            }
        ],
        "operators": [
            "shopsavvy_provider.operators.search.ShopSavvySearchOperator",
            "shopsavvy_provider.operators.offers.ShopSavvyOffersOperator",
            "shopsavvy_provider.operators.price_history.ShopSavvyPriceHistoryOperator",
        ],
        "sensors": [
            "shopsavvy_provider.sensors.price.ShopSavvyPriceSensor",
        ],
        "hook-class-names": [
            "shopsavvy_provider.hooks.shopsavvy.ShopSavvyHook",
        ],
    }
