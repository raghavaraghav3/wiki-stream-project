from pyflink.table import EnvironmentSettings, TableEnvironment

def run_wiki_analytics():
    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    table_env = TableEnvironment.create(settings)

    # Source — Kafka ingest
    table_env.execute_sql("""
                          CREATE TABLE wiki_stream (
                                                       `user`  STRING,
                                                       `title` STRING,
                                                       `bot`   BOOLEAN,
                                                       `ts`    AS PROCTIME()
                          ) WITH (
                                'connector'                    = 'kafka',
                                'topic'                        = 'wiki-edits',
                                'properties.bootstrap.servers' = 'kafka:29092',
                                'properties.group.id'          = 'pyflink-group',
                                'scan.startup.mode'            = 'latest-offset',
                                'format'                       = 'json',
                                'json.ignore-parse-errors'     = 'true'
                                )
                          """)

    # Sink — write Edit War alerts to Kafka
    table_env.execute_sql("""
                          CREATE TABLE wiki_alerts (
                                                       title        STRING,
                                                       edit_count   BIGINT,
                                                       window_start TIMESTAMP(3),
                                                       window_end   TIMESTAMP(3)
                          ) WITH (
                                'connector'                    = 'kafka',
                                'topic'                        = 'wiki-alerts',
                                'properties.bootstrap.servers' = 'kafka:29092',
                                'format'                       = 'json'
                                )
                          """)

    # Logic — detect Edit Wars and write to sink
    print("PyFlink Job Started: Watching Wikipedia for Edit Wars...")

    table_env.execute_sql("""
                          INSERT INTO wiki_alerts
                          SELECT
                              title,
                              COUNT(*)    AS edit_count,
                              window_start,
                              window_end
                          FROM TABLE(
                                  HOP(TABLE wiki_stream, DESCRIPTOR(ts), INTERVAL '5' SECONDS, INTERVAL '1' MINUTES)
                               )
                          GROUP BY title, window_start, window_end
                          HAVING COUNT(*) > 5
                          """).wait()

if __name__ == '__main__':
    run_wiki_analytics()