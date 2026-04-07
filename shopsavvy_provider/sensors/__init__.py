"""ShopSavvy Airflow sensors."""

from shopsavvy_provider.sensors.price import ShopSavvyPriceSensor

__all__ = ["ShopSavvyPriceSensor"]
