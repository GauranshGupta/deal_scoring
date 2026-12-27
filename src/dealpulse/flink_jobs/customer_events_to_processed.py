"""First DealPulse PyFlink job: Kafka customer-events -> Kafka processed topic.

Run this job inside the Flink cluster after the Kafka connector JAR is installed.
The job is deliberately small: it validates the common event envelope and
forwards valid JSON records unchanged. Stateful business processing comes later.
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
from pyflink.datastream.functions import FilterFunction


class ValidDealPulseEvent(FilterFunction):
    """Keep records whose JSON envelope follows the DealPulse event contract."""

    def filter(self, value: str) -> bool:
        from dealpulse.flink_jobs.event_validation import is_valid_event_json

        return is_valid_event_json(value)


def build_job(
    bootstrap_servers: str = "kafka:29092",
    input_topic: str = "customer-events",
    output_topic: str = "dealpulse-processed-events",
    group_id: str = "dealpulse-customer-event-validator",
):
    """Build and return the streaming execution environment and dataflow."""
    from pyflink.common import Configuration

    config = Configuration()
    env = StreamExecutionEnvironment.get_execution_environment(config)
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

    records = env.from_source(
        source,
        WatermarkStrategy.no_watermarks(),
        "dealpulse-customer-events-source",
        type_info=Types.STRING(),
    )

    valid_records = records.filter(ValidDealPulseEvent()).name(
        "validate-dealpulse-event-envelope"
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

    valid_records.sink_to(sink).name("dealpulse-processed-events-sink")
    return env


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="kafka:29092")
    parser.add_argument("--input-topic", default="customer-events")
    parser.add_argument("--output-topic", default="dealpulse-processed-events")
    parser.add_argument(
        "--group-id", default="dealpulse-customer-event-validator"
    )
    args = parser.parse_args()

    env = build_job(
        bootstrap_servers=args.bootstrap_servers,
        input_topic=args.input_topic,
        output_topic=args.output_topic,
        group_id=args.group_id,
    )
    env.execute("DealPulse customer events validation")


if __name__ == "__main__":
    main()
