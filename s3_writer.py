import os
import boto3
import time
import json
from confluent_kafka import Consumer
from dotenv import load_dotenv
from botocore.exceptions import ClientError


def flush_to_s3(records):
    if not records:
        return
    key = f"orders/{int(time.time())}.json"
    body = "\n".join(json.dumps(r) for r in records)
    s3.put_object(
        Bucket = os.environ["BUCKET_NAME"],
        Key = key,
        Body = body.encode("utf-8")
    )
    print(f"Writing {len(records)} to s3://{os.environ['BUCKET_NAME']}/{key}")


load_dotenv()

s3 = boto3.client("s3")
try:
    s3.head_bucket(Bucket='gnlm-kafka-demo-nana')
    print("Connected -> bucket exists and accessible.")
except ClientError as e:
    print("Error:", e.response['Error']['Code'], e.response['Error']['Message'])

consumer_config = {
    "bootstrap.servers": 'localhost:9092',
    "group.id": os.environ["BUCKET_NAME"],
    "auto.offset.reset": "earliest",
}
consumer = Consumer(consumer_config)
consumer.subscribe(['orders'])

BATCH_SIZE = 500
FLUSH_INTERVAL = 25
buffer = []
last_flush = time.time()
while True:
    msg = consumer.poll(timeout=1.0)
    if msg is not None and not msg.error():
        data = json.loads(msg.value().decode("utf-8"))
        buffer.append(data)
    now = time.time()

    if len(buffer) > BATCH_SIZE or (now - last_flush) > FLUSH_INTERVAL:
        flush_to_s3(buffer)
        buffer = []
        last_flush = now



