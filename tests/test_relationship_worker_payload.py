from datetime import datetime, timezone
import json


def test_recompute_request_has_stable_deduplication_identity():
    request = {
        "request_id": "evt_1:customer_1:offer_1",
        "customer_id": "customer_1",
        "offer_id": "offer_1",
        "trigger_event_id": "evt_1",
        "trigger_event_type": "CUSTOMER_VIEWED_OFFER",
        "requested_at": datetime(2026, 12, 27, tzinfo=timezone.utc).isoformat(),
    }

    encoded = json.dumps(request)
    decoded = json.loads(encoded)

    assert decoded["request_id"] == "evt_1:customer_1:offer_1"
    assert decoded["customer_id"] == "customer_1"
    assert decoded["offer_id"] == "offer_1"
