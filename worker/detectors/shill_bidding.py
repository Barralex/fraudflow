"""Shill bidding detector.

Identifies coordinated bidding rings where multiple buyer accounts place bids
on the same seller's items from the same IP address or device -- a strong
signal that the seller is artificially inflating prices.
"""

import time
from collections import defaultdict, deque

WINDOW_SECONDS = 3600  # 1-hour sliding window.
COLLUDING_BIDDER_THRESHOLD = 3  # Minimum distinct bidders from the same IP/device.


class ShillBiddingDetector:
    """Detect coordinated bidding from shared IPs/devices."""

    def __init__(self) -> None:
        # (seller_id, ip_or_device) -> deque of (timestamp, user_id)
        self._bid_log: dict[tuple, deque] = defaultdict(deque)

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

        if event_type != "bid":
            return {"fraud_score": 0.0, "fraud_type": "shill_bidding", "details": ""}

        seller_id = event.get("seller_id")
        user_id = event.get("user_id")
        ip = event.get("ip_address", "")
        device = event.get("device_id", "")

        if not seller_id or not user_id:
            return {"fraud_score": 0.0, "fraud_type": "shill_bidding", "details": ""}

        now = time.time()
        cutoff = now - WINDOW_SECONDS
        max_score = 0.0
        detail_parts: list[str] = []

        # Check both IP and device as grouping keys.
        grouping_keys: list[tuple[str, str]] = []
        if ip:
            grouping_keys.append(("ip", ip))
        if device:
            grouping_keys.append(("device", device))

        for key_type, key_value in grouping_keys:
            bucket_key = (seller_id, key_type, key_value)
            window = self._bid_log[bucket_key]
            self._purge(window, cutoff)
            window.append((now, user_id))

            distinct_bidders = {uid for _, uid in window}
            count = len(distinct_bidders)

            if count >= COLLUDING_BIDDER_THRESHOLD:
                # Score scales from 0.7 at threshold to 1.0 at 2x threshold.
                score = min(1.0, 0.7 + 0.3 * (
                    (count - COLLUDING_BIDDER_THRESHOLD) / COLLUDING_BIDDER_THRESHOLD
                ))
                if score > max_score:
                    max_score = score
                detail_parts.append(
                    f"{count} bidders share {key_type}={key_value} on seller={seller_id}"
                )

        details = "; ".join(detail_parts)
        return {
            "fraud_score": round(max_score, 4),
            "fraud_type": "shill_bidding",
            "details": details,
        }
