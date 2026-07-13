import json
import time
import requests

from confluent_kafka import Producer

producer_config = {
    "bootstrap.servers": "localhost:9092"
}

producer = Producer(producer_config)

def delivery_report(err, msg):
    if err:
        print(f"❌ Delivery failed: {err}")
    else:
        print(f"✅ Delivered {msg.value().decode('utf-8')}")
        print(f"✅ Delivered to {msg.topic()} : partition {msg.partition()} : at offset {msg.offset()}")

while True:
    try:
        response = requests.get("https://api.coinpaprika.com/v1/tickers/btc-bitcoin").json()
        order = {
            "id": response['id'],
            "name": response['name'],
            "symbol": response['symbol'],
            "beta": response['beta_value'],
            "price": response['quotes']['USD']['price'],
            "volume_24h": response['quotes']['USD']['volume_24h'],
            "market_cap": response['quotes']['USD']['market_cap'],
        }
        value = json.dumps(order).encode("utf-8")

        producer.produce(
            topic="orders",
            value=value,
            callback=delivery_report
        )

        producer.flush()
    except requests.exceptions.RequestException as re:
        print(f"API request failed: {re}")
    except KeyError as ke:
        print(f"Missing expected field: {ke}")
    except KeyboardInterrupt:
        print("\n🔴 Stopping fetch")

    time.sleep(5)