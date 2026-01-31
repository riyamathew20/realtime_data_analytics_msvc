from confluent_kafka import Consumer
import json
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import boto3
import time
import uuid

# ---------------- Kafka Config ----------------
consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "parquet-etl-group",
    "auto.offset.reset": "earliest"
})

consumer.subscribe(["orders"])

# ---------------- MinIO Config ----------------
s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id="minioadmin",
    aws_secret_access_key="minioadmin123",
)

BUCKET = "datalake"

# ---------------- ETL Settings ----------------
BATCH_SIZE = 10000
BATCH_TIMEOUT = 60  # seconds

buffer = []
last_flush_time = time.time()

print("🚀 Kafka → Parquet ETL started")

while True:
    msgs = consumer.consume(num_messages=1000)
    for msg in msgs:
        if msg is None or msg.error():
            continue
        buffer.append(json.loads(msg.value().decode("utf-8")))

    now = time.time()
    if len(buffer) >= BATCH_SIZE or (now - last_flush_time) >= BATCH_TIMEOUT:
        if buffer:
            df = pd.json_normalize(buffer)
            table = pa.Table.from_pandas(df)
            file_name = f"orders_{uuid.uuid4()}.parquet"
            pq.write_table(table, file_name)
            s3.upload_file(file_name, BUCKET, f"raw/orders/{file_name}")
            print(f"✅ Wrote {len(buffer)} events → {file_name}")
            buffer.clear()
            last_flush_time = now
