"""
ShopSavvyPriceSensor — wait until a product's price drops below a threshold.
"""

from typing import Any, Dict, List, Optional

try:  # Airflow 3: public Task SDK location
    from airflow.sdk import BaseSensorOperator
except ImportError:  # Airflow 2.x
    from airflow.sensors.base import BaseSensorOperator

from shopsavvy_provider.hooks.shopsavvy import ShopSavvyHook


class ShopSavvyPriceSensor(BaseSensorOperator):
    """
    Sensor that polls ShopSavvy until a product's lowest current offer price
    drops to or below ``target_price``.

    The sensor fires (returns ``True``) as soon as *any* retailer's offer
    meets the threshold.  When it fires, it pushes the matching offers to
    XCom under the key ``matching_offers`` so downstream tasks can act on
    the result (e.g. send a Slack alert, trigger a purchase workflow).

    Use ``poke_interval`` and ``timeout`` (inherited from
    ``BaseSensorOperator``) to control polling frequency and maximum wait
    time.

    Example — check every hour, give up after 7 days::

        sensor = ShopSavvyPriceSensor(
            task_id="wait_for_price_drop",
            identifier="B0CHBNXN1G",
            target_price=149.99,
            retailer="amazon.com",      # optional — check all retailers
            poke_interval=3600,         # seconds between checks
            timeout=60 * 60 * 24 * 7,  # 7 days
            mode="reschedule",          # free the worker slot between pokes
        )

    :param identifier: Product identifier — barcode, ASIN, URL, model number,
        or product name.
    :param target_price: Alert threshold.  The sensor fires when the lowest
        offer price is <= this value.
    :param retailer: Optionally check a specific retailer only.
    :param conn_id: ShopSavvy Airflow connection ID (default: ``shopsavvy_default``).
    """

    template_fields = ("identifier",)
    ui_color = "#fce4ec"

    def __init__(
        self,
        *,
        identifier: str,
        target_price: float,
        retailer: Optional[str] = None,
        conn_id: str = ShopSavvyHook.default_conn_name,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.identifier = identifier
        self.target_price = target_price
        self.retailer = retailer
        self.conn_id = conn_id

    def poke(self, context: Dict[str, Any]) -> bool:
        hook = ShopSavvyHook(conn_id=self.conn_id)
        self.log.info(
            "Checking price for %r (target: %.2f)",
            self.identifier,
            self.target_price,
        )

        response = hook.get_current_offers(
            identifier=self.identifier,
            retailer=self.retailer,
        )

        qualifying = self._find_qualifying_offers(response)

        if qualifying:
            lowest = min(o["price"] for o in qualifying)
            self.log.info(
                "Price threshold met — lowest qualifying offer: %.2f (target: %.2f)",
                lowest,
                self.target_price,
            )
            context["ti"].xcom_push(key="matching_offers", value=qualifying)
            return True

        # Log the current lowest so operators know the sensor is working
        all_offers = self._all_offers(response)
        if all_offers:
            current_lowest = min(
                (o.get("price") for o in all_offers if isinstance(o.get("price"), (int, float))),
                default=None,
            )
            if current_lowest is not None:
                self.log.info(
                    "Current lowest price %.2f is above target %.2f — continuing to wait.",
                    current_lowest,
                    self.target_price,
                )
        else:
            self.log.info("No offers found for %r yet.", self.identifier)

        return False

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _all_offers(self, response: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Extract all offer dicts from the response."""
        data = response.get("data", [])
        offers: List[Dict[str, Any]] = []
        if isinstance(data, list):
            for item in data:
                item_offers = item.get("offers", [])
                if isinstance(item_offers, list):
                    offers.extend(item_offers)
        return offers

    def _find_qualifying_offers(self, response: Dict[str, Any]) -> List[Dict[str, Any]]:
        """Return all offers whose price is at or below the target."""
        qualifying: List[Dict[str, Any]] = []
        for offer in self._all_offers(response):
            price = offer.get("price")
            if isinstance(price, (int, float)) and price <= self.target_price:
                qualifying.append(offer)
        return qualifying
