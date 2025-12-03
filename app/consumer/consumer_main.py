import asyncio
from confluent_kafka import Consumer
import json
import time

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_NAME = "kafka-topics"
consumer = None

def consume2():
    global consumer
    
    try:
        while True:
            msgs = consumer.consume(10000, timeout=5.0)
            print("👉 msgs length:", len(msgs))
            total_buy_qty = 0.0
            total_sell_qty = 0.0
            for msg in msgs:
                if msg is None:
                    continue
                if msg.error():
                    print("⚠ 메시지 오류:", msg.error())
                    continue
                
                trade = json.loads(msg.value().decode("utf-8"))

                if trade["side"] == "buy":
                    total_buy_qty += trade["qty"]
                else:
                    total_sell_qty += trade["qty"]
            if total_buy_qty >total_sell_qty:
                print(f"📈 매수 우위 - 총 매수량: {total_buy_qty}, 총 매도량: {total_sell_qty}")
            else:
                print(f"📉 매도 우위 - 총 매수량: {total_buy_qty}, 총 매도량: {total_sell_qty}")
    except KeyboardInterrupt:
        print("🛑 중지 신호 수신, 종료 중...")
    finally:
        consumer.close()
        print("🛑 Kafka Consumer stopped")

def make_comsuer(topic_name):
    global consumer
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": f"my-group-{int(time.time())}",
            "auto.offset.reset": "earliest"
        }
    )
    consumer.subscribe([topic_name])
    print("Kafka Consumer initialized and subscribed to topic:", topic_name)
    return consumer


if __name__ == "__main__":
    consumer = make_comsuer(TOPIC_NAME)
    consume2()
