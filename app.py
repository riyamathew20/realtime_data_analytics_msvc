from fastapi import FastAPI
from confluent_kafka import Producer
from svc.orderService import generate_order_event
import json
import time
import threading

app = FastAPI()

conf = {
    "bootstrap.servers": "localhost:9092"
}

producer = Producer(conf)

def produce_orders():
    
    while True:
        
        event = generate_order_event()
        
        producer.produce(
            "orders",
            value=json.dumps(event)
        )
        

        print("Produced order:", event["order_id"], "Count:", cnt)
        
        time.sleep(0.001) 
        

@app.on_event("startup")
def start_producer():
    thread = threading.Thread(target=produce_orders, daemon=True)
    thread.start()

@app.get("/health")
def health():
    return {"status": "orders service running"}
