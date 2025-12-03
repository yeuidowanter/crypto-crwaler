import asyncio
import json
import websockets
import time
import uuid
from app.service.storage import save_price, save_trade
import app.ingestion.kafka_producer as kp


queue = asyncio.Queue()

# Binance BTC/USDT trade stream
BINANCE_STREAM = "wss://stream.binance.com:9443/ws/btcusdt@trade"

last_log = time.time()
count = 0

process_count = 0
process_log = time.time()

async def binance_ws_listen():
    

    while True:  # 연결이 끊어지면 자동 재연결
        try:
            async with websockets.connect(BINANCE_STREAM) as ws:
                print("🚀 Binance WebSocket 연결됨")

                while True:
                    msg = await ws.recv()
                    data = json.loads(msg)
                    await queue.put(data)
                    
                
        except Exception as e:
            print(f"⚠️ Binance WebSocket 연결 오류: {e}. 5초 후 재연결 시도...")
            await asyncio.sleep(5)

def format_trade(data):
    """WebSocket trade 메시지를 우리가 원하는 JSON format으로 가공"""
    trade = {
        "id": str(uuid.uuid4()),
        "price": float(data["p"]),
        "timestamp": int(data["T"]),
        "qty": float(data["q"]),
        "side": "sell" if data["m"] else "buy"
    }
    return trade

def derilvery_report(err, msg):
    if err is not None:
        print(f"⚠️ 메시지 전송 실패: {err}")
    else:
        print(f"✅ 메시지 전송 성공: {msg.value().decode('utf-8')} [{msg.partition()}] at offset {msg.offset()}")


async def produce_data():
    while True:
        data = await queue.get()

        trade_json_obj = format_trade(data)   # 그냥 여기서 바로 가공하면 됨

        kafka_msg = json.dumps(trade_json_obj).encode("utf-8")

        kp.producer.produce("kafka-topics", kafka_msg, callback=derilvery_report)
        
    

        


        
