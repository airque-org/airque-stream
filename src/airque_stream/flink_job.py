"""Connect the rules to Kafka and Flink state. No rule is implemented here.

Submit with deploy/run_job.py. Configuration comes from $AIRQUE_CONFIG in every container.
"""
from __future__ import annotations

import os

from pyflink.common import Row, Time, Types
from pyflink.datastream import KeyedProcessFunction, MapFunction, StreamExecutionEnvironment
from pyflink.datastream.state import StateTtlConfig, ValueStateDescriptor
from pyflink.table import StreamTableEnvironment

from .config import DEMO_KEY, load_config
from .rules import track
from .rules.pipeline import partition_key, screen
from .schemas import ControlV1, DlqV1, RawV1, SourceStatusV1, StateV1

JOB_NAME = "airque-stream-etl"
OUTPUT = Types.ROW_NAMED(["kind", "k", "v"], [Types.STRING(), Types.STRING(), Types.STRING()])


class Screen(MapFunction):
    """Row(key, line, partition, offset) -> (state key, key, screen() result, line for the track)."""

    def open(self, runtime_context):
        self.cfg = load_config()
        self.demo = self.cfg.pseudonym_key() == DEMO_KEY

    def map(self, row):
        raw_ref = f"raw-{row[2]}-{row[3]}"
        out = screen(self.cfg, row[1], raw_ref, demo_key=self.demo)
        line = row[1] if isinstance(out, (RawV1, SourceStatusV1)) else None
        return partition_key(out, row[0], raw_ref), row[0], out, line


class Track(KeyedProcessFunction):
    """One TrackState per (run_id, aircraft), kept as track.dump(). No timers, no Flink watermarks."""

    def open(self, runtime_context):
        self.cfg = load_config()
        self.key = self.cfg.pseudonym_key()
        descriptor = ValueStateDescriptor("track_v2", Types.STRING())
        # Only cleans up after runs that never sent "end".
        ttl_min = int(os.environ.get("AIRQUE_STATE_TTL_MIN") or 24 * 60)
        descriptor.enable_time_to_live(StateTtlConfig.new_builder(Time.minutes(ttl_min)).build())
        self.state = runtime_context.get_state(descriptor)

    def process_element(self, value, context):
        _, key, record, line = value
        if isinstance(record, SourceStatusV1):   # as it came in, keyed by airport
            yield Row("status", record.airport, line)
            return
        outputs = [record]
        if isinstance(record, RawV1):
            state = track.load(self.state.value())
            outputs = track.step(self.cfg, self.key, state, record, line)
            self.state.update(track.dump(state))
        elif isinstance(record, ControlV1):
            text = self.state.value()
            if text is None:   # nothing known about this aircraft: no output, no state
                return
            state = track.load(text)
            outputs = track.flush(self.cfg, self.key, state)
            if record.control == "end":
                self.state.clear()
            else:
                self.state.update(track.dump(state))
        for out in outputs:
            if isinstance(out, StateV1):
                yield Row("state", out.aircraft_id, out.model_dump_json())
            elif isinstance(out, DlqV1):
                yield Row("dlq", key, out.model_dump_json())
            else:
                yield Row("audit", out.event_id, out.model_dump_json())


def _kafka_table(t, cfg, name, extra="", columns=""):
    t.execute_sql(f"""
        CREATE TABLE {name}_t (k STRING, v STRING{columns}) WITH (
          'connector' = 'kafka',
          'topic' = '{cfg.topic(name)}',
          'properties.bootstrap.servers' = '{cfg.kafka.bootstrap}',
          'key.format' = 'raw', 'key.fields' = 'k',
          'value.format' = 'raw', 'value.fields-include' = 'EXCEPT_KEY',
          'sink.delivery-guarantee' = 'at-least-once'
          {extra})""")


def main():
    cfg = load_config()
    cfg.pseudonym_key()   # fail at submission, not inside a task
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(5_000)   # where to and how to restart: FLINK_PROPERTIES in compose
    t = StreamTableEnvironment.create(env)
    t.get_config().set("pipeline.name", JOB_NAME)
    _kafka_table(t, cfg, "raw", f""",
          'properties.group.id' = '{JOB_NAME}',
          'scan.startup.mode' = 'group-offsets',
          'properties.auto.offset.reset' = 'earliest'""", columns=""",
          p INT METADATA FROM 'partition' VIRTUAL, o BIGINT METADATA FROM 'offset' VIRTUAL""")
    for name in ("state", "dlq", "audit", "status"):
        _kafka_table(t, cfg, name)

    out = (t.to_data_stream(t.from_path("raw_t"))
           .map(Screen())
           .key_by(lambda value: value[0], key_type=Types.STRING())
           .process(Track(), output_type=OUTPUT))
    t.create_temporary_view("routed", t.from_data_stream(out))
    statements = t.create_statement_set()
    for name in ("state", "dlq", "audit", "status"):
        statements.add_insert_sql(f"INSERT INTO {name}_t SELECT k, v FROM routed WHERE kind = '{name}'")
    statements.execute()
