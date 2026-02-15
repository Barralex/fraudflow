"""Refund abuse detector.

Tracks the ratio of refunds to purchases per user over a rolling window.
Users who refund more than half of their recent purchases are flagged.
"""

from collections import defaultdict, deque

WINDOW_SIZE = 20
REFUND_RATIO_THRESHOLD = 0.5


class RefundAbuseDetector:
    """Detect users with abnormally high refund rates."""

    def __init__(self) -> None:
        # user_id -> deque of booleans (True = refund, False = purchase).
        # We keep at most WINDOW_SIZE entries per user.
        self._history: dict[str, deque] = defaultdict(lambda: deque(maxlen=WINDOW_SIZE))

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
        user_id = event.get("user_id")

        if not user_id or event_type not in ("purchase", "refund"):
            return {"fraud_score": 0.0, "fraud_type": "refund_abuse", "details": ""}

        is_refund = event_type == "refund"
        self._history[user_id].append(is_refund)

        history = self._history[user_id]
        total = len(history)

        if total < 4:
            # Not enough data to judge.
            return {"fraud_score": 0.0, "fraud_type": "refund_abuse", "details": ""}

        refund_count = sum(1 for r in history if r)
        ratio = refund_count / total

        if ratio <= REFUND_RATIO_THRESHOLD:
            return {"fraud_score": 0.0, "fraud_type": "refund_abuse", "details": ""}

        # Scale linearly from threshold (score ~0.5) to 100 % refunds (score 1.0).
        score = 0.5 + 0.5 * ((ratio - REFUND_RATIO_THRESHOLD) / (1.0 - REFUND_RATIO_THRESHOLD))
        score = min(score, 1.0)

        details = f"refund_ratio={ratio:.2f} ({refund_count}/{total} in last {WINDOW_SIZE})"

        return {
            "fraud_score": round(score, 4),
            "fraud_type": "refund_abuse",
            "details": details,
        }
