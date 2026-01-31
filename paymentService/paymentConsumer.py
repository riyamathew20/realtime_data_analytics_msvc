from confluent_kafka import Consumer
import json
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import boto3
import time
import uuid

consumer = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "payment-consumer-group",
    "auto.offset.reset": "earliest"
})

consumer.subscribe(["payments"])

s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id="minioadmin",
    aws_secret_access_key="minioadmin123",
)

BUCKET = "datalake"
BATCH_SIZE = 500
BATCH_TIMEOUT = 30

buffer = []
last_flush = time.time()

print("🚀 Payment Consumer started")

while True:
    msgs = consumer.consume(100)
    for msg in msgs:
        if msg is None or msg.error():
            continue
        buffer.append(json.loads(msg.value().decode()))

    if buffer and (len(buffer) >= BATCH_SIZE or time.time() - last_flush > BATCH_TIMEOUT):
        df = pd.json_normalize(buffer)
        table = pa.Table.from_pandas(df)
        filename = f"payments_{uuid.uuid4()}.parquet"
        pq.write_table(table, filename)
        s3.upload_file(filename, BUCKET, f"raw/payments/{filename}")
        print(f"✅ Stored {len(buffer)} payment events")
        buffer.clear()
        last_flush = time.time()
