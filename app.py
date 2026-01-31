from fastapi import FastAPI
from confluent_kafka import Producer, Consumer
from svc.userservice import generate_user_event
from svc.orderservice import generate_order_event
from svc.paymentservice import generate_payment_event
import json
import threading
import time

app = FastAPI()

producer = Producer({"bootstrap.servers": "localhost:9092"})

order_consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "payment-service-group",
    "auto.offset.reset": "latest"
})
order_consumer.subscribe(["orders"])

# ---------------- USER SERVICE ----------------
def user_service():
    while True:
        event = generate_user_event()
        producer.produce("users", json.dumps(event))
        producer.poll(0)
        print("👤 User event produced")
        time.sleep(5)

# ---------------- ORDER SERVICE ----------------
def order_service():
    while True:
        event = generate_order_event()
        producer.produce("orders", json.dumps(event))
        producer.poll(0)
        print("📦 Order event produced")
        time.sleep(3)

# ---------------- PAYMENT SERVICE ----------------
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
def start_all_services():
    threading.Thread(target=user_service, daemon=True).start()
    threading.Thread(target=order_service, daemon=True).start()
    threading.Thread(target=payment_service, daemon=True).start()

@app.get("/health")
def health():
    return {"status": "user, order & payment services running"}
