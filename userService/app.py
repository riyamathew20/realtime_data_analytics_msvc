from fastapi import FastAPI
from confluent_kafka import Producer
from usersService import generate_user_event
import json
import time

app = FastAPI()

producer = Producer({"bootstrap.servers": "localhost:9092"})

@app.on_event("startup")
def start_user_service():
    while True:
        event = generate_user_event()
        producer.produce("users", json.dumps(event))
        producer.poll(0)
        print("👤 User event produced")
        time.sleep(200000)

@app.get("/health")
def health():
    return {"service": "user", "status": "running"}
