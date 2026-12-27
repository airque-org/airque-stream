"""T0 spike: PyFlink reads one Kafka topic and writes another one with a message key.

Run inside the jobmanager: flink run -d -py t0_passthrough.py
"""
from pyflink.common import Row, Types
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import StreamTableEnvironment

env = StreamExecutionEnvironment.get_execution_environment()
t = StreamTableEnvironment.create(env)
t.execute_sql("""
    CREATE TABLE src (v STRING) WITH (
      'connector' = 'kafka', 'topic' = 'adsb.raw.v1',
      'properties.bootstrap.servers' = 'kafka:9092', 'properties.group.id' = 't0',
      'scan.startup.mode' = 'earliest-offset', 'value.format' = 'raw')""")
t.execute_sql("""
    CREATE TABLE dst (k STRING, v STRING) WITH (
      'connector' = 'kafka', 'topic' = 'adsb.state.v1',
      'properties.bootstrap.servers' = 'kafka:9092',
      'key.format' = 'raw', 'key.fields' = 'k',
      'value.format' = 'raw', 'value.fields-include' = 'EXCEPT_KEY')""")
out = t.to_data_stream(t.from_path("src")).map(
    lambda r: Row(r[0].split(":", 1)[0], r[0]), output_type=Types.ROW_NAMED(["k", "v"], [Types.STRING(), Types.STRING()]))
t.from_data_stream(out).execute_insert("dst")
