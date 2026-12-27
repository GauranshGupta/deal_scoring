import json

from dealpulse.relationships.relationship_index import RelationshipIndex


def make_event(
    event_id="evt_1",
    event_type="CUSTOMER_VIEWED_OFFER",
    customer_id="customer_1",
    offer_id="offer_1",
    occurred_at="2026-12-27T12:00:00Z",
):
    return json.dumps(
        {
            "event_id": event_id,
            "event_type": event_type,
            "schema_version": "1.0",
            "occurred_at": occurred_at,
            "produced_at": occurred_at,
            "source": "test",
            "entity_id": customer_id,
            "payload": {"customer_id": customer_id, "offer_id": offer_id},
        }
    )


def test_view_creates_pair_and_both_reverse_indexes():
    index = RelationshipIndex()

    result = index.apply_customer_event(make_event())

    assert result.applied
    assert len(index) == 1
    assert index.get_offers_for_customer("customer_1") == ("offer_1",)
    assert index.get_customers_for_offer("offer_1") == ("customer_1",)


def test_click_and_save_aggregate_on_same_pair():
    index = RelationshipIndex()
    index.apply_customer_event(make_event("evt_1", "CUSTOMER_VIEWED_OFFER"))
    index.apply_customer_event(make_event("evt_2", "CUSTOMER_CLICKED_OFFER"))
    index.apply_customer_event(make_event("evt_3", "CUSTOMER_SAVED_OFFER"))

    relationship = index.get_relationship("customer_1", "offer_1")
    assert relationship.total_interactions == 3
    assert relationship.interaction_counts == {
        "CUSTOMER_VIEWED_OFFER": 1,
        "CUSTOMER_CLICKED_OFFER": 1,
        "CUSTOMER_SAVED_OFFER": 1,
    }


def test_duplicate_event_id_does_not_double_count():
    index = RelationshipIndex()
    raw = make_event()
    assert index.apply_customer_event(raw).applied

    result = index.apply_customer_event(raw)

    assert not result.applied
    assert result.reason == "DUPLICATE_EVENT"
    assert index.get_relationship("customer_1", "offer_1").total_interactions == 1


def test_event_for_another_offer_creates_another_pair():
    index = RelationshipIndex()
    index.apply_customer_event(make_event("evt_1", offer_id="offer_1"))
    index.apply_customer_event(make_event("evt_2", offer_id="offer_2"))

    assert index.get_offers_for_customer("customer_1") == ("offer_1", "offer_2")


def test_offer_reverse_lookup_returns_only_related_customers():
    index = RelationshipIndex()
    index.apply_customer_event(make_event("evt_1", customer_id="customer_1"))
    index.apply_customer_event(make_event("evt_2", customer_id="customer_2"))
    index.apply_customer_event(
        make_event("evt_3", customer_id="customer_3", offer_id="offer_2")
    )

    assert index.get_customers_for_offer("offer_1") == ("customer_1", "customer_2")


def test_customer_change_returns_only_that_customers_pairs():
    index = RelationshipIndex()
    index.apply_customer_event(make_event("evt_1", "CUSTOMER_VIEWED_OFFER", "customer_1", "offer_1"))
    index.apply_customer_event(make_event("evt_2", "CUSTOMER_SAVED_OFFER", "customer_1", "offer_2"))
    index.apply_customer_event(make_event("evt_3", "CUSTOMER_CLICKED_OFFER", "customer_2", "offer_1"))

    assert index.affected_pairs_for_customer("customer_1") == (
        ("customer_1", "offer_1"),
        ("customer_1", "offer_2"),
    )


def test_offer_change_returns_only_customers_related_to_that_offer():
    index = RelationshipIndex()
    index.apply_customer_event(make_event("evt_1", customer_id="customer_1", offer_id="offer_1"))
    index.apply_customer_event(make_event("evt_2", customer_id="customer_2", offer_id="offer_1"))
    index.apply_customer_event(make_event("evt_3", customer_id="customer_3", offer_id="offer_2"))

    assert index.affected_pairs_for_offer("offer_1") == (
        ("customer_1", "offer_1"),
        ("customer_2", "offer_1"),
    )


def test_rejects_search_event_without_offer_relationship():
    index = RelationshipIndex()
    raw = make_event(event_type="CUSTOMER_SEARCHED")
    result = index.apply_customer_event(raw)

    assert not result.applied
    assert len(index) == 0


def test_rejects_entity_customer_mismatch():
    event = json.loads(make_event())
    event["entity_id"] = "customer_other"
    index = RelationshipIndex()

    assert not index.apply_customer_event(json.dumps(event)).applied
    assert len(index) == 0


def test_rejects_malformed_json():
    index = RelationshipIndex()
    assert not index.apply_customer_event("{bad-json").applied
