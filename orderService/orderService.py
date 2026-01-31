import random
import json
from datetime import datetime, timezone

event_id_counter = 0

def current_utc_time():
    return datetime.now(timezone.utc).isoformat()

def generate_order_event():
    global event_id_counter
    event_id_counter += 1

    user_id = random.randint(1, 9999)
    order_id = random.randint(10000, 99999)

    event_type = random.choice(["order_created", "order_cancelled"])
    product_id = random.randint(1, 100)
    order_status_map = {
        "order_created": "CREATED",
        "order_cancelled": "CANCELLED"
    }

    quantity = random.randint(1, 5)
    price = round(random.uniform(100.0, 1000.0), 2)

    event = {
        "event_id": event_id_counter,
        "event_type": event_type,
        "event_time": current_utc_time(),

        "order_id": f"ORD_{order_id}",
        "user_id": f"USER_{user_id}",

        "items": [
            {
                "product_id": product_id,
                "quantity": quantity,
                "price": price
            }
        ],

        "order_total": round(quantity * price, 2),
        "currency": "INR",

        "order_status": order_status_map[event_type],
        "source": random.choice(["web", "mobile", "api"])
    }

    return event


