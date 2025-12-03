from confluent_kafka import Producer
import asyncio

producer = None
_polling_active = False


def kafka_poller_sync():

    global _polling_active
    global producer
    _polling_active = True
    
    print("Kafka Poller Thread Started")
    
    while _polling_active:
        producer.poll(1.0)
        
    print("Kafka Poller Thread Stopped")

def stop_poller():
    global _polling_active
    _polling_active = False

def init_producer():
    global producer
    try:
        if producer is None:
            producer = Producer({"bootstrap.servers": "localhost:9092"})
            print("Producer initialized successfully")
    except Exception as e:
        print(f"Failed to initialize producer: {e}")
    return producer

def close_producer():
    global producer
    try:
        if producer is not None:
            producer.flush()
    except Exception as e:
        print(f"Failed to close producer: {e}")
    finally:
        producer = None
