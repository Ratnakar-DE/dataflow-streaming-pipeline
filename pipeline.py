"""Apache Beam streaming pipeline: Pub/Sub -> BigQuery with dead-letter.

Portfolio example. The shape mirrors production streaming work:
validate at the edge, window on event time, and never let one bad
message stall the stream or disappear without a trace.

Run on Dataflow (see README) or with DirectRunner for a smoke test.
"""

from __future__ import annotations

import argparse

import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.transforms.window import FixedWindows
from apache_beam.utils.timestamp import Timestamp

from event_validation import parse_event

EVENT_SCHEMA = (
    "event_id:STRING,event_type:STRING,event_time:TIMESTAMP,"
    "customer_id:STRING,amount:FLOAT64"
)
DEAD_LETTER_SCHEMA = "raw_payload:STRING,failure_reason:STRING,failed_at:TIMESTAMP"


class ParseAndValidate(beam.DoFn):
    """Split the stream into good events and dead-letter records."""

    GOOD = "good"
    BAD = "bad"

    def process(self, raw: bytes):
        event, dead_letter = parse_event(raw)
        if event is not None:
            # Stamp the element with event time so windowing follows the
            # event, not the (possibly much later) arrival.
            ts = Timestamp.from_rfc3339(event["event_time"].replace("+00:00", "Z"))
            yield beam.pvalue.TaggedOutput(self.GOOD, (event, ts))
        else:
            yield beam.pvalue.TaggedOutput(self.BAD, dead_letter)


class WithEventTimestamp(beam.DoFn):
    def process(self, event_and_ts):
        event, ts = event_and_ts
        yield beam.utils.windowed_value.WindowedValue(
            event, ts, [beam.transforms.window.GlobalWindow()]
        )


def run(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--input_subscription", required=True)
    parser.add_argument("--output_table", required=True)
    parser.add_argument("--dead_letter_table", required=True)
    parser.add_argument("--window_minutes", type=int, default=5)
    parser.add_argument("--allowed_lateness_minutes", type=int, default=30)
    args, pipeline_args = parser.parse_known_args(argv)

    options = PipelineOptions(pipeline_args)
    options.view_as(StandardOptions).streaming = True

    with beam.Pipeline(options=options) as pipeline:
        parsed = (
            pipeline
            | "ReadPubSub" >> beam.io.ReadFromPubSub(subscription=args.input_subscription)
            | "ParseAndValidate" >> beam.ParDo(ParseAndValidate()).with_outputs(
                ParseAndValidate.GOOD, ParseAndValidate.BAD
            )
        )

        good = (
            parsed[ParseAndValidate.GOOD]
            | "StampEventTime" >> beam.ParDo(WithEventTimestamp())
            | "Window" >> beam.WindowInto(
                FixedWindows(args.window_minutes * 60),
                allowed_lateness=args.allowed_lateness_minutes * 60,
            )
        )

        good | "WriteEvents" >> beam.io.WriteToBigQuery(
            args.output_table,
            schema=EVENT_SCHEMA,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
        )

        parsed[ParseAndValidate.BAD] | "WriteDeadLetter" >> beam.io.WriteToBigQuery(
            args.dead_letter_table,
            schema=DEAD_LETTER_SCHEMA,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_IF_NEEDED,
        )


if __name__ == "__main__":
    run()
