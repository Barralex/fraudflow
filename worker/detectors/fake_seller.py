"""Fake seller detector.

Flags newly created seller accounts that exhibit abnormally high listing or
sale velocity, a strong indicator of drop-shipping scams or counterfeit goods
operations.
"""

import time
from collections import defaultdict, deque

HOUR_SECONDS = 3600
NEW_ACCOUNT_THRESHOLD_DAYS = 7
LISTING_VELOCITY_THRESHOLD = 20
SALE_VELOCITY_THRESHOLD = 10


class FakeSellerDetector:
    """Detect sellers with suspiciously high activity for their account age."""

    def __init__(self) -> None:
        # seller_id -> deque of (timestamp,) for listings created in the window
        self._listings: dict[str, deque] = defaultdict(deque)
        # seller_id -> deque of (timestamp,) for sales completed in the window
        self._sales: dict[str, deque] = defaultdict(deque)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    @staticmethod
    def _purge(window: deque, cutoff: float) -> None:
        """Remove entries older than *cutoff* from the left of *window*."""
        while window and window[0] < cutoff:
            window.popleft()

    def _record_event(self, seller_id: str, event_type: str, now: float) -> None:
        cutoff = now - HOUR_SECONDS
        if event_type == "listing_created":
            self._purge(self._listings[seller_id], cutoff)
            self._listings[seller_id].append(now)
        elif event_type == "sale_completed":
            self._purge(self._sales[seller_id], cutoff)
            self._sales[seller_id].append(now)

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
        seller_id = event.get("seller_id")

        if not seller_id or event_type not in ("listing_created", "sale_completed"):
            return {"fraud_score": 0.0, "fraud_type": "fake_seller", "details": ""}

        now = time.time()
        self._record_event(seller_id, event_type, now)

        # Determine account age.  The event may carry an explicit
        # ``account_created_at`` epoch; fall back to treating the seller as
        # established if the field is missing.
        account_created_at = event.get("account_created_at")
        if account_created_at is None:
            return {"fraud_score": 0.0, "fraud_type": "fake_seller", "details": ""}

        account_age_days = (now - account_created_at) / 86400

        if account_age_days >= NEW_ACCOUNT_THRESHOLD_DAYS:
            return {"fraud_score": 0.0, "fraud_type": "fake_seller", "details": ""}

        # Count activity in the last hour.
        cutoff = now - HOUR_SECONDS
        self._purge(self._listings[seller_id], cutoff)
        self._purge(self._sales[seller_id], cutoff)

        listing_count = len(self._listings[seller_id])
        sale_count = len(self._sales[seller_id])

        score = 0.0
        reasons: list[str] = []

        if listing_count > LISTING_VELOCITY_THRESHOLD:
            score = max(score, min(listing_count / (LISTING_VELOCITY_THRESHOLD * 2), 1.0))
            reasons.append(f"{listing_count} listings in 1h")

        if sale_count > SALE_VELOCITY_THRESHOLD:
            score = max(score, min(sale_count / (SALE_VELOCITY_THRESHOLD * 2), 1.0))
            reasons.append(f"{sale_count} sales in 1h")

        details = (
            f"account_age={account_age_days:.1f}d; {'; '.join(reasons)}"
            if reasons
            else ""
        )

        return {"fraud_score": round(score, 4), "fraud_type": "fake_seller", "details": details}
