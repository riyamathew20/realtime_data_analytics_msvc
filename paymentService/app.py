from fastapi import FastAPI
from confluent_kafka import Producer, Consumer
from paymentService import generate_payment_event
import json
import threading

app = FastAPI()

producer = Producer({
    "bootstrap.servers": "localhost:9092"
})

order_consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "payment-service-group",
    "auto.offset.reset": "latest"
})

order_consumer.subscribe(["orders"])

def payment_service():
    while True:
        msg = order_consumer.poll(1.0)
        if msg is None or msg.error():
            continue

        order_event = json.loads(msg.value().decode())
        if order_event["event_type"] == "order_created":
            payment_event = generate_payment_event(order_event)
            producer.produce("payments", json.dumps(payment_event))
            producer.poll(0)
            print("💳 Payment event produced")

@app.on_event("startup")
def start_payment_service():
    threading.Thread(target=payment_service, daemon=True).start()

@app.get("/health")
def health():
    return {"service": "payment-service", "status": "running"}
