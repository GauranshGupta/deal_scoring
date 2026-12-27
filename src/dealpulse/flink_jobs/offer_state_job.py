"""Flink keyed state job for versioned offer snapshots.

Kafka offer-events -> validate -> key_by(offer_id) -> ValueState ->
Kafka dealpulse-offer-state.
"""

from __future__ import annotations

import argparse
import json

from pyflink.common import Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaSink,
    KafkaRecordSerializationSchema,
    DeliveryGuarantee,
    KafkaOffsetsInitializer,
)
from pyflink.datastream.functions import FilterFunction, KeyedProcessFunction
from pyflink.datastream.state import ValueStateDescriptor


class ValidOfferEvent(FilterFunction):
    def filter(self, raw_event: str) -> bool:
        from dealpulse.flink_jobs.offer_state import is_valid_offer_event_json

        return is_valid_offer_event_json(raw_event)


class OfferIdKeySelector:
    def __call__(self, raw_event: str) -> str:
        event = json.loads(raw_event)
        return event["payload"]["offer_id"]


class LatestOfferSnapshot(KeyedProcessFunction):
    def open(self, runtime_context):
        descriptor = ValueStateDescriptor(
            "latest-offer-snapshot-event",
            Types.STRING(),
        )
        self.offer_state = runtime_context.get_state(descriptor)

    def process_element(self, value, ctx):
        from dealpulse.flink_jobs.offer_state import apply_offer_snapshot

        current = self.offer_state.value()
        updated = apply_offer_snapshot(current, value)
        if updated is not None and updated != current:
            self.offer_state.update(updated)
            yield updated


def build_job(
    bootstrap_servers: str = "kafka:29092",
    input_topic: str = "offer-events",
    output_topic: str = "dealpulse-offer-state",
    group_id: str = "dealpulse-offer-state",
):
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(10_000)

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(bootstrap_servers)
        .set_topics(input_topic)
        .set_group_id(group_id)
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )

    raw_events = env.from_source(
        source,
        WatermarkStrategy.no_watermarks(),
        "offer-events-kafka-source",
        type_info=Types.STRING(),
    )

    valid_events = raw_events.filter(ValidOfferEvent()).name("validate-offer-snapshots")
    latest_offers = (
        valid_events
        .key_by(OfferIdKeySelector(), key_type=Types.STRING())
        .process(LatestOfferSnapshot(), output_type=Types.STRING())
        .name("maintain-latest-offer-snapshot")
    )

    sink = (
        KafkaSink.builder()
        .set_bootstrap_servers(bootstrap_servers)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(output_topic)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )
    latest_offers.sink_to(sink).name("offer-state-kafka-sink")
    return env


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="kafka:29092")
    parser.add_argument("--input-topic", default="offer-events")
    parser.add_argument("--output-topic", default="dealpulse-offer-state")
    parser.add_argument("--group-id", default="dealpulse-offer-state")
    args = parser.parse_args()

    build_job(
        bootstrap_servers=args.bootstrap_servers,
        input_topic=args.input_topic,
        output_topic=args.output_topic,
        group_id=args.group_id,
    ).execute("DealPulse offer keyed state")


if __name__ == "__main__":
    main()
