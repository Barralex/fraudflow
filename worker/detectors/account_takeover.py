"""Account takeover detector.

Watches for login events from a previously unseen IP **and** device, followed
by a high-value purchase within a short time window -- a classic indicator of
credential-stuffing or session-hijacking attacks.
"""

import time
from collections import defaultdict, deque

HISTORY_TTL_SECONDS = 86400  # Keep IP/device history for 24 h.
PURCHASE_WINDOW_SECONDS = 600  # 10 minutes after suspicious login.
HIGH_VALUE_THRESHOLD = 500.0  # Dollar amount.


class AccountTakeoverDetector:
    """Detect purchases from newly observed IP/device combinations."""

    def __init__(self) -> None:
        # user_id -> set of known IPs
        self._known_ips: dict[str, set] = defaultdict(set)
        # user_id -> set of known device fingerprints
        self._known_devices: dict[str, set] = defaultdict(set)
        # user_id -> deque of (timestamp, ip, device) for suspicious logins
        self._suspicious_logins: dict[str, deque] = defaultdict(deque)
        # user_id -> timestamp of last history cleanup
        self._last_cleanup: dict[str, float] = {}

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _cleanup(self, user_id: str, now: float) -> None:
        """Evict stale suspicious-login records."""
        window = self._suspicious_logins[user_id]
        cutoff = now - PURCHASE_WINDOW_SECONDS
        while window and window[0][0] < cutoff:
            window.popleft()

    def _maybe_gc(self, user_id: str, now: float) -> None:
        """Periodically trim known-IP/device sets to avoid unbounded growth."""
        last = self._last_cleanup.get(user_id, 0.0)
        if now - last < HISTORY_TTL_SECONDS:
            return
        # Simple strategy: reset the sets so stale devices age out.
        self._known_ips[user_id] = set()
        self._known_devices[user_id] = set()
        self._last_cleanup[user_id] = now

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

        if not user_id:
            return {"fraud_score": 0.0, "fraud_type": "account_takeover", "details": ""}

        now = time.time()
        self._maybe_gc(user_id, now)

        # ---- Handle login events ------------------------------------
        if event_type == "login":
            ip = event.get("ip_address", "")
            device = event.get("device_id", "")

            new_ip = ip and ip not in self._known_ips[user_id]
            new_device = device and device not in self._known_devices[user_id]

            # Always learn the IP/device after checking novelty.
            if ip:
                self._known_ips[user_id].add(ip)
            if device:
                self._known_devices[user_id].add(device)

            if new_ip and new_device:
                self._suspicious_logins[user_id].append((now, ip, device))

            return {"fraud_score": 0.0, "fraud_type": "account_takeover", "details": ""}

        # ---- Handle purchase events ---------------------------------
        if event_type == "purchase":
            self._cleanup(user_id, now)

            amount = float(event.get("amount", 0))
            suspicious = self._suspicious_logins[user_id]

            if suspicious and amount >= HIGH_VALUE_THRESHOLD:
                latest = suspicious[-1]
                elapsed = now - latest[0]
                score = min(1.0, 0.7 + 0.3 * (amount / 5000.0))
                details = (
                    f"new_ip={latest[1]} new_device={latest[2]} "
                    f"amount=${amount:.2f} elapsed={elapsed:.0f}s"
                )
                return {
                    "fraud_score": round(score, 4),
                    "fraud_type": "account_takeover",
                    "details": details,
                }

        return {"fraud_score": 0.0, "fraud_type": "account_takeover", "details": ""}
