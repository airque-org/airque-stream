"""Connect the rules to Kafka and Flink state. No rule is implemented here.

Submit with deploy/run_job.py. Configuration comes from $AIRQUE_CONFIG in every container.
"""
from __future__ import annotations

from pyflink.common import Row, Time, Types
from pyflink.datastream import KeyedProcessFunction, MapFunction, StreamExecutionEnvironment
from pyflink.datastream.state import MapStateDescriptor, StateTtlConfig
from pyflink.table import StreamTableEnvironment

from .config import DEMO_KEY, load_config
from .rules import dedupe
from .rules.pipeline import finish, screen
from .schemas import DlqV1, RawV1, StateV1

JOB_NAME = "airque-stream-etl"
OUTPUT = Types.ROW_NAMED(["kind", "k", "v"], [Types.STRING(), Types.STRING(), Types.STRING()])


class Screen(MapFunction):
    """Row(key, line, partition, offset) -> (state key, key, screen() result)."""

    def open(self, runtime_context):
        self.cfg = load_config()
        self.demo = self.cfg.pseudonym_key() == DEMO_KEY

    def map(self, row):
        out = screen(self.cfg, row[1], f"raw-{row[2]}-{row[3]}", demo_key=self.demo)
        partition = "|".join(dedupe.state_key(out)) if isinstance(out, RawV1) else ""
        return partition, row[0], out


class SeenTimes:
    """The set interface dedupe.step() expects, on top of Flink MapState."""

    def __init__(self, state):
        self.state = state

    def __contains__(self, t_ms):
        return self.state.contains(t_ms)

    def add(self, t_ms):
        self.state.put(t_ms, True)


class Finish(KeyedProcessFunction):
    def open(self, runtime_context):
        self.cfg = load_config()
        self.key = self.cfg.pseudonym_key()
        descriptor = MapStateDescriptor("seen_t_ms", Types.LONG(), Types.BOOLEAN())
        descriptor.enable_time_to_live(StateTtlConfig.new_builder(Time.days(1)).build())
        self.seen = SeenTimes(runtime_context.get_map_state(descriptor))

    def process_element(self, value, context):
        _, key, out = value
        if isinstance(out, RawV1):
            out = finish(self.cfg, self.key, self.seen, out)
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
          'value.format' = 'raw', 'value.fields-include' = 'EXCEPT_KEY'
          {extra})""")


def main():
    cfg = load_config()
    cfg.pseudonym_key()   # fail at submission, not inside a task
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(10_000)   # every 10 s; recovery is Phase 2
    t = StreamTableEnvironment.create(env)
    t.get_config().set("pipeline.name", JOB_NAME)
    _kafka_table(t, cfg, "raw", f""",
          'properties.group.id' = '{JOB_NAME}',
          'scan.startup.mode' = 'group-offsets',
          'properties.auto.offset.reset' = 'earliest'""", columns=""",
          p INT METADATA FROM 'partition' VIRTUAL, o BIGINT METADATA FROM 'offset' VIRTUAL""")
    for name in ("state", "dlq", "audit"):
        _kafka_table(t, cfg, name)

    out = (t.to_data_stream(t.from_path("raw_t"))
           .map(Screen())
           .key_by(lambda value: value[0], key_type=Types.STRING())
           .process(Finish(), output_type=OUTPUT))
    t.create_temporary_view("routed", t.from_data_stream(out))
    statements = t.create_statement_set()
    for name in ("state", "dlq", "audit"):
        statements.add_insert_sql(f"INSERT INTO {name}_t SELECT k, v FROM routed WHERE kind = '{name}'")
    statements.execute()
