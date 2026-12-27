"""PyFlink job: Kafka customer-events -> validated, event-time-stamped output.

The job validates the common event envelope and occurred_at timestamp, assigns
event time, generates bounded-out-of-orderness watermarks, and forwards valid
JSON records unchanged. Stateful business processing comes later.
"""

from __future__ import annotations

import argparse

from pyflink.common import Duration, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaSink,
    KafkaRecordSerializationSchema,
    DeliveryGuarantee,
)
from pyflink.datastream.connectors.kafka import KafkaOffsetsInitializer
from pyflink.datastream.functions import FilterFunction


WATERMARK_OUT_OF_ORDERNESS_SECONDS = 5


class ValidDealPulseEvent(FilterFunction):
    """Keep records whose JSON envelope follows the DealPulse event contract."""

    def filter(self, value: str) -> bool:
        from dealpulse.flink_jobs.event_validation import is_valid_event_json

        return is_valid_event_json(value)


class ValidEventTimestamp(FilterFunction):
    """Keep records with a parseable, timezone-aware occurred_at timestamp."""

    def filter(self, value: str) -> bool:
        from dealpulse.flink_jobs.event_time import parse_event_timestamp_ms

        return parse_event_timestamp_ms(value) is not None


class OccurredAtTimestampAssigner(TimestampAssigner):
    """Assign the event's occurred_at timestamp, expressed in epoch milliseconds."""

    def extract_timestamp(self, value: str, record_timestamp: int) -> int:
        from dealpulse.flink_jobs.event_time import parse_event_timestamp_ms

        timestamp_ms = parse_event_timestamp_ms(value)
        # Invalid timestamps are filtered immediately downstream. Returning
        # the previous timestamp here keeps the assigner total and safe.
        return timestamp_ms if timestamp_ms is not None else record_timestamp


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

    raw_records = env.from_source(
        source,
        WatermarkStrategy.no_watermarks(),
        "dealpulse-customer-events-source",
        type_info=Types.STRING(),
    )

    valid_envelopes = raw_records.filter(ValidDealPulseEvent()).name(
        "validate-dealpulse-event-envelope"
    )

    # Apply the Python timestamp assigner downstream of from_source. This keeps
    # timestamp extraction in the Python operator path for this PyFlink version.
    watermark_strategy = (
        WatermarkStrategy.for_bounded_out_of_orderness(
            Duration.of_seconds(WATERMARK_OUT_OF_ORDERNESS_SECONDS)
        )
        .with_timestamp_assigner(OccurredAtTimestampAssigner())
    )
    event_time_records = valid_envelopes.assign_timestamps_and_watermarks(
        watermark_strategy
    ).name("assign-occurred-at-and-generate-watermarks")

    valid_timestamp_records = event_time_records.filter(ValidEventTimestamp()).name(
        "validate-occurred-at-timestamp"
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

    valid_timestamp_records.sink_to(sink).name("dealpulse-processed-events-sink")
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
    env.execute("DealPulse customer events event-time validation")


if __name__ == "__main__":
    main()
