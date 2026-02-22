docker compose down

docker compose build --no-cache

docker compose up -d

docker exec infra-kafka-1 kafka-topics --bootstrap-server kafka:29092 --create --topic wiki-edits --partitions 3 --replication-factor 1

docker exec infra-kafka-1 kafka-topics --bootstrap-server kafka:29092 --list

docker exec -it infra-jobmanager-1 ./bin/sql-client.sh 



CREATE TABLE wiki_stream (
    `user` STRING,
    `title` STRING,
    `server_name` STRING,
    `type` STRING,
    `bot` BOOLEAN,
    `ts` AS PROCTIME() -- This adds a "Processing Time" column for windowing later
) WITH (
    'connector' = 'kafka',
    'topic' = 'wiki-edits',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-consumer-group',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);







SELECT `user`, `title`, `server_name`
FROM wiki_stream
WHERE bot = false;