"""Resolve recompute requests against latest broadcast customer and offer state.

Inputs:
  dealpulse-customer-state
  dealpulse-offer-state
  dealpulse-recompute-requests

Outputs:
  dealpulse-scores
  dealpulse-scoring-unresolved

This MVP broadcasts reference snapshots to scoring subtasks. Requests are keyed
by customer-offer pair. If either snapshot is missing, a request is retained in
checkpointed keyed state and retried for a bounded period before being routed
to the unresolved topic.
"""
from __future__ import annotations

import argparse
import json

from pyflink.common import Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    DeliveryGuarantee,
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.functions import KeyedBroadcastProcessFunction, MapFunction
from pyflink.datastream.output_tag import OutputTag
from pyflink.datastream.state import MapStateDescriptor, ValueStateDescriptor

from dealpulse.scoring.state_resolution import (
    pair_key,
    parse_recompute_request,
    parse_reference_snapshot,
    reference_state_key,
    resolve_recompute_request,
)

REFERENCE_STATE = MapStateDescriptor(
    "latest-customer-and-offer-snapshots",
    Types.STRING(),
    Types.STRING(),
)
UNRESOLVED_TAG = OutputTag("unresolved-recompute-requests", Types.STRING())
RETRY_INTERVAL_MS = 1_000
MAX_RETRIES = 30


class PairKeySelector:
    def __call__(self, raw_request: str) -> str:
        request = json.loads(raw_request)
        return pair_key(request["customer_id"], request["offer_id"])


class TagReferenceSnapshot(MapFunction):
    def __init__(self, kind: str):
        self.kind = kind

    def map(self, raw_event: str) -> str:
        parsed = parse_reference_snapshot(raw_event)
        if parsed is None or parsed["kind"] != self.kind:
            return ""
        return json.dumps({
            "kind": parsed["kind"],
            "entity_id": parsed["entity_id"],
            "version": parsed["version"],
            "raw_event": raw_event,
        }, separators=(",", ":"))


class ValidRecomputeRequest(MapFunction):
    def map(self, raw_request: str) -> str:
        return raw_request if parse_recompute_request(raw_request) is not None else ""


class ResolveLatestPair(KeyedBroadcastProcessFunction):
    """Pair-keyed resolver with bounded retries for missing reference snapshots."""

    def open(self, runtime_context):
        self.pending_request = runtime_context.get_state(
            ValueStateDescriptor("pending-recompute-request", Types.STRING())
        )
        self.retry_count = runtime_context.get_state(
            ValueStateDescriptor("missing-snapshot-retry-count", Types.INT())
        )

    def _try_resolve(self, raw_request: str, broadcast_state):
        request = parse_recompute_request(raw_request)
        if request is None:
            return None
        customer_raw = broadcast_state.get(reference_state_key("customer", request["customer_id"]))
        offer_raw = broadcast_state.get(reference_state_key("offer", request["offer_id"]))
        if customer_raw is None or offer_raw is None:
            return None
        customer_event = json.loads(customer_raw)
        offer_event = json.loads(offer_raw)
        return resolve_recompute_request(request, customer_event, offer_event)

    def _clear_pending(self):
        self.pending_request.clear()
        self.retry_count.clear()

    def process_element(self, value, ctx):
        request = parse_recompute_request(value)
        if request is None:
            return
        broadcast_state = ctx.get_broadcast_state(REFERENCE_STATE)
        result = self._try_resolve(value, broadcast_state)
        if result is not None:
            self._clear_pending()
            yield result
            return

        already_pending = self.pending_request.value() is not None
        self.pending_request.update(value)
        if not already_pending:
            self.retry_count.update(0)
            ctx.timer_service().register_processing_time_timer(
                ctx.timer_service().current_processing_time() + RETRY_INTERVAL_MS
            )

    def process_broadcast_element(self, value, ctx):
        if not value:
            return
        try:
            update = json.loads(value)
        except (TypeError, json.JSONDecodeError):
            return
        if update.get("kind") not in {"customer", "offer"}:
            return
        raw_event = update.get("raw_event")
        parsed = parse_reference_snapshot(raw_event)
        if parsed is None or parsed["kind"] != update["kind"]:
            return

        state = ctx.get_broadcast_state(REFERENCE_STATE)
        key = reference_state_key(parsed["kind"], parsed["entity_id"])
        current_raw = state.get(key)
        if current_raw is not None:
            current = parse_reference_snapshot(current_raw)
            if current is not None and parsed["version"] <= current["version"]:
                return
        state.put(key, raw_event)

    def on_timer(self, timestamp, ctx):
        pending = self.pending_request.value()
        if pending is None:
            self.retry_count.clear()
            return

        result = self._try_resolve(pending, ctx.get_broadcast_state(REFERENCE_STATE))
        if result is not None:
            self._clear_pending()
            yield result
            return

        retries = (self.retry_count.value() or 0) + 1
        self.retry_count.update(retries)
        if retries >= MAX_RETRIES:
            request = parse_recompute_request(pending)
            unresolved = {
                "event_type": "SCORING_REFERENCE_STATE_UNAVAILABLE",
                "request_id": request["request_id"],
                "customer_id": request["customer_id"],
                "offer_id": request["offer_id"],
                "retry_count": retries,
                "reason": "customer or offer snapshot was not observed before retry limit",
            }
            ctx.output(
                UNRESOLVED_TAG,
                json.dumps(unresolved, separators=(",", ":"), sort_keys=True),
            )
            self._clear_pending()
            return

        ctx.timer_service().register_processing_time_timer(
            ctx.timer_service().current_processing_time() + RETRY_INTERVAL_MS
        )


def _source(bootstrap_servers: str, topic: str, group_id: str):
    return (
        KafkaSource.builder()
        .set_bootstrap_servers(bootstrap_servers)
        .set_topics(topic)
        .set_group_id(group_id)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )


def _sink(bootstrap_servers: str, topic: str):
    return (
        KafkaSink.builder()
        .set_bootstrap_servers(bootstrap_servers)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(topic)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )


def build_job(
    bootstrap_servers: str = "kafka:29092",
    customer_state_topic: str = "dealpulse-customer-state",
    offer_state_topic: str = "dealpulse-offer-state",
    request_topic: str = "dealpulse-recompute-requests",
    output_topic: str = "dealpulse-scores",
    unresolved_topic: str = "dealpulse-scoring-unresolved",
    group_id: str = "dealpulse-scoring-state-resolution",
):
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(10_000)

    customer_events = env.from_source(
        _source(bootstrap_servers, customer_state_topic, group_id + "-customers"),
        WatermarkStrategy.no_watermarks(),
        "customer-reference-state-source",
        type_info=Types.STRING(),
    )
    offer_events = env.from_source(
        _source(bootstrap_servers, offer_state_topic, group_id + "-offers"),
        WatermarkStrategy.no_watermarks(),
        "offer-reference-state-source",
        type_info=Types.STRING(),
    )
    requests = env.from_source(
        _source(bootstrap_servers, request_topic, group_id + "-requests"),
        WatermarkStrategy.no_watermarks(),
        "recompute-request-source",
        type_info=Types.STRING(),
    )

    customer_reference_updates = customer_events.map(
        TagReferenceSnapshot("customer"), output_type=Types.STRING()
    ).name("tag-customer-reference-snapshots")
    offer_reference_updates = offer_events.map(
        TagReferenceSnapshot("offer"), output_type=Types.STRING()
    ).name("tag-offer-reference-snapshots")

    reference_updates = customer_reference_updates.union(offer_reference_updates)
    valid_requests = requests.map(
        ValidRecomputeRequest(), output_type=Types.STRING()
    ).filter(lambda value: value != "").name("validate-recompute-requests")

    resolved = (
        valid_requests
        .key_by(PairKeySelector(), key_type=Types.STRING())
        .connect(reference_updates.broadcast(REFERENCE_STATE))
        .process(ResolveLatestPair(), output_type=Types.STRING())
        .name("resolve-latest-customer-offer-state-and-score")
    )

    resolved.sink_to(_sink(bootstrap_servers, output_topic)).name(
        "personalized-score-kafka-sink"
    )
    resolved.get_side_output(UNRESOLVED_TAG).sink_to(
        _sink(bootstrap_servers, unresolved_topic)
    ).name("unresolved-scoring-request-kafka-sink")
    return env


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="kafka:29092")
    parser.add_argument("--customer-state-topic", default="dealpulse-customer-state")
    parser.add_argument("--offer-state-topic", default="dealpulse-offer-state")
    parser.add_argument("--request-topic", default="dealpulse-recompute-requests")
    parser.add_argument("--output-topic", default="dealpulse-scores")
    parser.add_argument("--unresolved-topic", default="dealpulse-scoring-unresolved")
    parser.add_argument("--group-id", default="dealpulse-scoring-state-resolution")
    args = parser.parse_args()

    build_job(
        bootstrap_servers=args.bootstrap_servers,
        customer_state_topic=args.customer_state_topic,
        offer_state_topic=args.offer_state_topic,
        request_topic=args.request_topic,
        output_topic=args.output_topic,
        unresolved_topic=args.unresolved_topic,
        group_id=args.group_id,
    ).execute("DealPulse scoring state resolution")


if __name__ == "__main__":
    main()
