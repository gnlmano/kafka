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
        tickers = requests.get("https://api.coinpaprika.com/v1/tickers?quotes=USD").json()
        for t in tickers:
            order = {
                "id":               t['id'],
                "name":             t['name'],
                "symbol":           t['symbol'],
                "beta":             t['beta_value'],
                "first_data_at":    t['first_data_at'],
                "last_updated":     t['last_updated'],
                "price":            t['quotes']['USD']['price'],
                "volume_24h":       t['quotes']['USD']['volume_24h'],
                "market_cap":       t['quotes']['USD']['market_cap']
            }
            print(order)

            producer.produce(
                topic="orders",
                key = t['id'],
                value=json.dumps(order).encode('utf-8'),
                callback=delivery_report
            )
            producer.poll(0)
        producer.flush()
        # flush() blocks your code until every message you've queued with produce() has actually been sent to the broker and acknowledged.

    except requests.exceptions.RequestException as re:
        print(f"API request failed: {re}")
    except KeyError as ke:
        print(f"Missing expected field: {ke}")
    except KeyboardInterrupt:
        print("\n🔴 Stopping fetch")

    time.sleep(10)

