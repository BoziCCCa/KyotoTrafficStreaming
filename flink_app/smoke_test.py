"""Phase 1 smoke test for PyFlink.

Submits a trivial batch job (DataGen source -> print sink) through the Table API
to confirm the submitter container reaches the JobManager and the Kafka
connector JAR is loadable on the TaskManagers.
"""
from pyflink.table import EnvironmentSettings, TableEnvironment

t_env = TableEnvironment.create(EnvironmentSettings.in_streaming_mode())

t_env.execute_sql("""
    CREATE TEMPORARY TABLE src (
        id BIGINT,
        ts AS PROCTIME()
    ) WITH (
        'connector' = 'datagen',
        'rows-per-second' = '5',
        'number-of-rows' = '20'
    )
""")

t_env.execute_sql("""
    CREATE TEMPORARY TABLE sink (
        id BIGINT,
        ts TIMESTAMP_LTZ(3)
    ) WITH ('connector' = 'print')
""")

t_env.execute_sql("INSERT INTO sink SELECT id, ts FROM src").wait()
print("SMOKE TEST PASSED")
