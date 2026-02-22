import json
import os
import time
import requests
from confluent_kafka import Producer

KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'kafka:29092')
KAFKA_TOPIC = 'wiki-edits'
WIKI_URL = 'https://stream.wikimedia.org/v2/stream/recentchange'

producer = Producer({'bootstrap.servers': KAFKA_BROKER})

def delivery_report(err, msg):
    if err is not None:
        print(f"❌ Delivery failed: {err}")

def process_event(change):
    #print(f"RAW: {change.get('server_name')} | {change.get('type')}")
    if change.get('server_name') != 'en.wikipedia.org':
        return
    if change.get('type') != 'edit':
        return
    title = change.get('title', 'untitled')
    user = change.get('user', 'unknown')
    #print(f"{user} → {title}")
    producer.produce(
        KAFKA_TOPIC,
        key=title.encode('utf-8'),
        value=json.dumps(change).encode('utf-8'),
        callback=delivery_report
    )
    producer.poll(0)

print(f"Connecting to Wikipedia stream → Kafka({KAFKA_BROKER})")

while True:
    try:
        response = requests.get(
            WIKI_URL,
            stream=True,
            timeout=(10, None),
            headers={
                'User-Agent': 'WikiStreamProject/1.0 (ragav-learning-project; kafka-flink-pipeline)'
            }
        )
        for line in response.iter_lines():
            #print(f"RAW LINE: {line}")  # print everything, no filtering
            if line:
                decoded = line.decode('utf-8')
                if decoded.startswith('data:'):
                    data = decoded[5:].strip()
                    try:
                        process_event(json.loads(data))
                    except (ValueError, KeyError):
                        continue
    except KeyboardInterrupt:
        print("Stopping...")
        break
    except Exception as e:
        print(f"Stream dropped: {e}. Reconnecting in 5s...")
        time.sleep(5)

producer.flush()