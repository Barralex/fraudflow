"""Price manipulation detector.

Watches for the classic inflate-then-discount scheme: a seller raises the
price of an item significantly and then "discounts" it back to roughly the
original price within a short window, deceiving buyers into thinking they
are getting a deal.
"""

import time
from collections import defaultdict, deque

WINDOW_SECONDS = 48 * 3600  # 48-hour lookback.
PRICE_INCREASE_FACTOR = 2.0  # 100 % increase triggers tracking.
DISCOUNT_SIMILARITY = 0.3  # Discounted price within 30 % of original = suspicious.


class PriceManipulationDetector:
    """Detect inflate-then-discount pricing patterns."""

    def __init__(self) -> None:
        # item_id -> deque of (timestamp, price)
        self._price_history: dict[str, deque] = defaultdict(deque)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _purge(window: deque, cutoff: float) -> None:
        while window and window[0][0] < cutoff:
            window.popleft()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def detect(self, event: dict, context: dict) -> dict:
        """Return a fraud score for the given event.

        Parameters
        ----------
        event : dict
            The marketplace event payload.
        context : dict
            Shared context dict (currently unused by this detector).

        Returns
        -------
        dict with keys ``fraud_score``, ``fraud_type``, ``details``.
        """
        event_type = event.get("event_type", "")

        if event_type != "price_change":
            return {"fraud_score": 0.0, "fraud_type": "price_manipulation", "details": ""}

        item_id = event.get("item_id")
        new_price = event.get("new_price")

        if item_id is None or new_price is None:
            return {"fraud_score": 0.0, "fraud_type": "price_manipulation", "details": ""}

        new_price = float(new_price)
        now = time.time()
        cutoff = now - WINDOW_SECONDS

        history = self._price_history[item_id]
        self._purge(history, cutoff)

        score = 0.0
        details = ""

        # Look for the pattern: an earlier low price, followed by an inflated
        # price, and the current event bringing it back down close to the
        # original.
        if len(history) >= 2:
            # Find the minimum price *before* the most recent entry (the peak).
            prices = [p for _, p in history]
            baseline = min(prices[:-1]) if len(prices) > 1 else prices[0]
            peak = prices[-1]

            if (
                peak >= baseline * PRICE_INCREASE_FACTOR
                and new_price <= baseline * (1 + DISCOUNT_SIMILARITY)
            ):
                # The deeper the discount relative to the peak, the more
                # suspicious.
                discount_ratio = 1.0 - (new_price / peak) if peak > 0 else 0.0
                score = min(1.0, 0.7 + 0.3 * discount_ratio)
                details = (
                    f"item={item_id} baseline=${baseline:.2f} "
                    f"peak=${peak:.2f} now=${new_price:.2f}"
                )

        # Always record the new price.
        history.append((now, new_price))

        return {
            "fraud_score": round(score, 4),
            "fraud_type": "price_manipulation",
            "details": details,
        }
