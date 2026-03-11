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
# [Consumer setup remains the same]

print(f"Notification Service Monitoring Kafka...", flush=True)
for message in consumer:
    event = message.value
    # Dynamic recommendation based on real model output
    recommendation = "Plant appears normal. Keep monitoring." if event['healthy'] == 'yes' else "Possible infection detected. Consult specialist."
    
    print(f"--- DYNAMIC ALERT ---", flush=True)
    print(f"Prediction: {event['detail']}", flush=True)
    print(f"Action: {recommendation}", flush=True)
    print(f"----------------------", flush=True)