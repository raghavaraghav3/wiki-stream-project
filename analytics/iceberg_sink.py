from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import StreamTableEnvironment

def run_iceberg_sink():
    # Create StreamEnv first, then wrap TableEnv around it
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(60000)  # commit to Iceberg every 60s
    table_env = StreamTableEnvironment.create(env)

    table_env.execute_sql("""
        CREATE CATALOG nessie_catalog WITH (
            'type'                 = 'iceberg',
            'catalog-impl'         = 'org.apache.iceberg.nessie.NessieCatalog',
            'uri'                  = 'http://nessie:19120/api/v1',
            'ref'                  = 'main',
            'warehouse'            = 's3://warehouse/',
            'io-impl'              = 'org.apache.iceberg.aws.s3.S3FileIO',
            's3.endpoint'          = 'http://minio:9000',
            's3.access-key-id'     = 'minioadmin',
            's3.secret-access-key' = 'minioadmin',
            's3.path-style-access' = 'true',
            'client.region'        = 'us-east-1'
        )
    """)

    table_env.execute_sql("USE CATALOG nessie_catalog")
    table_env.execute_sql("CREATE DATABASE IF NOT EXISTS wiki")
    table_env.execute_sql("USE wiki")

    table_env.execute_sql("""
                          CREATE TEMPORARY TABLE kafka_source (
            `user`        STRING,
            `title`       STRING,
            `bot`         BOOLEAN,
            `server_name` STRING,
            `comment`     STRING,
            `ts`          AS PROCTIME()
        ) WITH (
            'connector'                    = 'kafka',
            'topic'                        = 'wiki-edits',
            'properties.bootstrap.servers' = 'kafka:29092',
            'properties.group.id'          = 'iceberg-sink-group',
            'scan.startup.mode'            = 'latest-offset',
            'format'                       = 'json',
            'json.ignore-parse-errors'     = 'true'
        )
                          """)

    table_env.execute_sql("""
                          CREATE TABLE IF NOT EXISTS raw_edits (
                                                                   `user`        STRING,
                                                                   `title`       STRING,
                                                                   `bot`         BOOLEAN,
                                                                   `server_name` STRING,
                                                                   `comment`     STRING,
                                                                   `ingest_time` TIMESTAMP(3)
                              ) PARTITIONED BY (server_name)
                              WITH ('write.format.default' = 'parquet')
                          """)

    print("Iceberg sink job started...")

    table_env.execute_sql("""
                          INSERT INTO raw_edits
                          SELECT
                              `user`,
                              `title`,
                              `bot`,
                              `server_name`,
                              `comment`,
                              CURRENT_TIMESTAMP AS ingest_time
                          FROM kafka_source
                          """).wait()

if __name__ == '__main__':
    run_iceberg_sink()