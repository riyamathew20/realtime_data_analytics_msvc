from fastapi import FastAPI
from confluent_kafka import Producer
from confluent_kafka import Consumer
from orderService import generate_order_event
import json
import threading
import time

app = FastAPI()

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "order-service-group",
    "auto.offset.reset": "earliest"
})


producer = Producer({
    "bootstrap.servers": "localhost:9092"
})

consumer.subscribe(["users"])

def order_service():
    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue

        user_event = json.loads(msg.value().decode())

        if msg!=None:
            print("👤 User received:", user_event["user_id"])
            for i in range(10):
                order_event = generate_order_event()
                producer.produce("orders", json.dumps(order_event))
                producer.poll(0)

            print("📦 10 orders created for user")

@app.on_event("startup")
def start_order_service():
    threading.Thread(target=order_service, daemon=True).start()

@app.get("/health")
def health():
    return {"service": "order-service", "status": "running"}
