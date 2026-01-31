import random
from datetime import datetime, timezone

event_id_counter = 0

def current_utc_time():
    return datetime.now(timezone.utc).isoformat()

def generate_user_event():
    global event_id_counter
    event_id_counter += 1

    user_id = random.randint(1, 9999)
    event_type = random.choice([
        "user_created",
        "user_updated"
    ])

    event = {
        "event_id": event_id_counter,
        "event_type": event_type,
        "event_time": current_utc_time(),

        "entity_type": "user",

        "user_id": f"USER_{user_id}",
        "order_id": None,
        "payment_id": None,

        "payload": {
            "email": f"user{user_id}@example.com",
            "country": random.choice(["IN", "US", "UK"]),
            "signup_source": random.choice(["web", "mobile"]),
            "user_status": "ACTIVE"
        },

        "source": random.choice(["web", "mobile", "api"])
    }

    return event
