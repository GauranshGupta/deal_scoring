"""Flink keyed state job for customer profile snapshots.

Kafka customer-profile-events -> key_by(customer_id) -> ValueState -> Kafka
dealpulse-customer-state.

The job stores the latest profile event per customer. A strictly higher
profile_version replaces the stored snapshot; duplicate or stale versions are
ignored. This is the first domain-state processor, not the scoring job.
"""

from __future__ import annotations

import argparse

from pyflink.common import Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaSink,
    KafkaRecordSerializationSchema,
    DeliveryGuarantee,
)
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer
from pyflink.datastream.functions import KeyedProcessFunction
from pyflink.datastream.state import ValueStateDescriptor


class CustomerIdKeySelector:
    def __call__(self, raw_event: str) -> str:
        import json

        event = json.loads(raw_event)
        return event["payload"]["customer_id"]


class LatestCustomerProfile(KeyedProcessFunction):
    def open(self, runtime_context):
        descriptor = ValueStateDescriptor(
            "latest-customer-profile-event",
            Types.STRING(),
        )
        self.profile_state = runtime_context.get_state(descriptor)

    def process_element(self, value, ctx):
        from dealpulse.flink_jobs.customer_profile_state import (
            apply_customer_profile,
        )

        current = self.profile_state.value()
        updated = apply_customer_profile(current, value)

        if updated is not None and updated != current:
            self.profile_state.update(updated)
            yield updated


def build_job(
    bootstrap_servers: str = "kafka:29092",
    input_topic: str = "customer-profile-events",
    output_topic: str = "dealpulse-customer-state",
    group_id: str = "dealpulse-customer-profile-state",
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

    raw_profiles = env.from_source(
        source,
        WatermarkStrategy.no_watermarks(),
        "customer-profile-kafka-source",
        type_info=Types.STRING(),
    )

    keyed_profiles = raw_profiles.key_by(
        CustomerIdKeySelector(),
        key_type=Types.STRING(),
    )

    latest_profiles = keyed_profiles.process(
        LatestCustomerProfile(),
        output_type=Types.STRING(),
    ).name("maintain-latest-customer-profile")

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

    latest_profiles.sink_to(sink).name("customer-state-kafka-sink")
    return env


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="kafka:29092")
    parser.add_argument("--input-topic", default="customer-profile-events")
    parser.add_argument("--output-topic", default="dealpulse-customer-state")
    parser.add_argument("--group-id", default="dealpulse-customer-profile-state")
    args = parser.parse_args()

    env = build_job(
        bootstrap_servers=args.bootstrap_servers,
        input_topic=args.input_topic,
        output_topic=args.output_topic,
        group_id=args.group_id,
    )
    env.execute("DealPulse customer profile keyed state")


if __name__ == "__main__":
    main()
