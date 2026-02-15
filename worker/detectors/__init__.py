"""Detector registry for FraudFlow.

Import this module to get a ready-to-use list of all fraud detector instances.
"""

from detectors.account_takeover import AccountTakeoverDetector
from detectors.fake_seller import FakeSellerDetector
from detectors.price_manipulation import PriceManipulationDetector
from detectors.refund_abuse import RefundAbuseDetector
from detectors.shill_bidding import ShillBiddingDetector

ALL_DETECTORS = [
    FakeSellerDetector(),
    RefundAbuseDetector(),
    AccountTakeoverDetector(),
    ShillBiddingDetector(),
    PriceManipulationDetector(),
]

__all__ = [
    "ALL_DETECTORS",
    "FakeSellerDetector",
    "RefundAbuseDetector",
    "AccountTakeoverDetector",
    "ShillBiddingDetector",
    "PriceManipulationDetector",
]
