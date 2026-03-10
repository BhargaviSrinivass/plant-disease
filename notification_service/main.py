# notification_service/main.py
from kafka import KafkaConsumer
import json
import os

KAFKA_SERVER = os.getenv("KAFKA_SERVER", "localhost:9092")
consumer = KafkaConsumer(
    'disease.events',
    bootstrap_servers=KAFKA_SERVER,
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
    group_id='notification-group',
    auto_offset_reset='earliest' # Ensures you see messages sent while consumer was offline
)
print(f"Notification Service Started. Listening for {KAFKA_SERVER}...")
for message in consumer:
    event = message.value
    # Print prediction details
    print(f"--- NEW NOTIFICATION ---", flush=True)
    print(f"ID: {event['pred_id']}", flush=True)
    print(f"Model: {event.get('model', 'Unknown')}", flush=True)
    print(f"Healthy: {event['healthy']}", flush=True)
    print(f"------------------------", flush=True)