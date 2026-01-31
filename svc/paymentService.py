import random
from datetime import datetime, timezone

event_id_counter = 0

def current_utc_time():
    return datetime.now(timezone.utc).isoformat()

def generate_payment_event(order_event):
    global event_id_counter
    event_id_counter += 1

    success = random.choice([True, False])

    event_type = "payment_success" if success else "payment_failed"

    event = {
        "event_id": event_id_counter,
        "event_type": event_type,
        "event_time": current_utc_time(),

        "entity_type": "payment",

        "payment_id": f"PAY_{event_id_counter}",
        "order_id": order_event["order_id"],
        "user_id": order_event["user_id"],

        "payload": {
            "amount": order_event["payload"]["order_total"],
            "currency": "INR",
            "payment_method": random.choice(["UPI", "CARD", "NET_BANKING"]),
            "payment_status": "SUCCESS" if success else "FAILED"
        },

        "source": "payment_service"
    }

    return event
