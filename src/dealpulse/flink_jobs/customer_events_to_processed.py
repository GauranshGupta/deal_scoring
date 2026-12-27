"""PyFlink job with valid-event and dead-letter Kafka output paths."""

from __future__ import annotations

import argparse
import json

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
from pyflink.datastream.functions import FilterFunction, MapFunction


WATERMARK_OUT_OF_ORDERNESS_SECONDS = 5


class ValidDealPulseEvent(FilterFunction):
    """Keep records with both a valid envelope and valid event timestamp."""

    def filter(self, value: str) -> bool:
        from dealpulse.flink_jobs.event_validation import get_event_validation_error
        from dealpulse.flink_jobs.event_time import get_event_timestamp_error

        return (
            get_event_validation_error(value) is None
            and get_event_timestamp_error(value) is None
        )


class InvalidDealPulseEvent(FilterFunction):
    def filter(self, value: str) -> bool:
        from dealpulse.flink_jobs.event_validation import get_event_validation_error
        from dealpulse.flink_jobs.event_time import get_event_timestamp_error

        return (
            get_event_validation_error(value) is not None
            or get_event_timestamp_error(value) is not None
        )


class DeadLetterMapper(MapFunction):
    """Wrap the original record with a machine-readable validation reason."""

    def map(self, value: str) -> str:
        from dealpulse.flink_jobs.event_validation import get_event_validation_error
        from dealpulse.flink_jobs.event_time import get_event_timestamp_error

        reason = get_event_validation_error(value) or get_event_timestamp_error(value)
        return json.dumps(
            {
                "raw_event": value,
                "error_reason": reason or "UNKNOWN_VALIDATION_ERROR",
            },
            separators=(",", ":"),
        )


class OccurredAtTimestampAssigner(TimestampAssigner):
    def extract_timestamp(self, value: str, record_timestamp: int) -> int:
        from dealpulse.flink_jobs.event_time import parse_event_timestamp_ms

        timestamp_ms = parse_event_timestamp_ms(value)
        return timestamp_ms if timestamp_ms is not None else record_timestamp


def _build_kafka_sink(bootstrap_servers: str, topic: str, sink_name: str):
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
    input_topic: str = "customer-events",
    output_topic: str = "dealpulse-processed-events",
    dead_letter_topic: str = "dealpulse-dead-letter-events",
    group_id: str = "dealpulse-customer-event-validator",
):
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

    invalid_records = raw_records.filter(InvalidDealPulseEvent()).name(
        "route-invalid-events-to-dead-letter"
    )
    dead_letter_records = invalid_records.map(
        DeadLetterMapper(), output_type=Types.STRING()
    ).name("attach-dead-letter-reason")

    valid_records = raw_records.filter(ValidDealPulseEvent()).name(
        "validate-dealpulse-event-envelope"
    )

    watermark_strategy = (
        WatermarkStrategy.for_bounded_out_of_orderness(
            Duration.of_seconds(WATERMARK_OUT_OF_ORDERNESS_SECONDS)
        )
        .with_timestamp_assigner(OccurredAtTimestampAssigner())
    )
    event_time_records = valid_records.assign_timestamps_and_watermarks(
        watermark_strategy
    ).name("assign-occurred-at-and-generate-watermarks")

    event_time_records.sink_to(
        _build_kafka_sink(bootstrap_servers, output_topic, "processed")
    ).name("dealpulse-processed-events-sink")

    dead_letter_records.sink_to(
        _build_kafka_sink(bootstrap_servers, dead_letter_topic, "dead-letter")
    ).name("dealpulse-dead-letter-events-sink")

    return env


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap-servers", default="kafka:29092")
    parser.add_argument("--input-topic", default="customer-events")
    parser.add_argument("--output-topic", default="dealpulse-processed-events")
    parser.add_argument(
        "--dead-letter-topic", default="dealpulse-dead-letter-events"
    )
    parser.add_argument(
        "--group-id", default="dealpulse-customer-event-validator"
    )
    args = parser.parse_args()

    env = build_job(
        bootstrap_servers=args.bootstrap_servers,
        input_topic=args.input_topic,
        output_topic=args.output_topic,
        dead_letter_topic=args.dead_letter_topic,
        group_id=args.group_id,
    )
    env.execute("DealPulse customer events validation and dead-letter routing")


if __name__ == "__main__":
    main()
