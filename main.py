import websocket
import json
import threading
import queue
import time
import numpy as np
import yfinance as yf
from azure.iot.device import IoTHubDeviceClient, Message, MethodResponse


CONNECTION_STRING = "Azure connection string"
FINNHUB_API_KEY = "finnhub api key"


data_queue = queue.Queue()
active_ws = None
is_running = True
current_market = "CRYPTO"
current_symbol = "btcusdt"



class KalmanFilter1D:
    def __init__(self, process_noise=1e-5, measurement_noise=1e-2):
        self.Q = process_noise
        self.R = measurement_noise
        self.x_hat = None
        self.P = 1.0

    def update(self, measurement):
        if self.x_hat is None:
            self.x_hat = measurement
            return self.x_hat
        x_hat_minus = self.x_hat
        P_minus = self.P + self.Q
        K = P_minus / (P_minus + self.R)
        self.x_hat = x_hat_minus + K * (measurement - x_hat_minus)
        self.P = (1 - K) * P_minus
        return self.x_hat


kf = KalmanFilter1D()




def on_crypto_message(ws, message):
    try:
        data = json.loads(message)
        price = float(data['p'])
        data_queue.put({'price': price, 'market': 'CRYPTO', 'symbol': current_symbol.upper()})
    except:
        pass


def on_us_stock_message(ws, message):
    try:
        data = json.loads(message)
        if data['type'] == 'trade':
            price = float(data['data'][0]['p'])
            data_queue.put({'price': price, 'market': 'US_STOCK', 'symbol': current_symbol.upper()})
    except:
        pass


def stream_crypto(symbol):
    global active_ws
    socket_url = f"wss://stream.binance.com:9443/ws/{symbol.lower()}@aggTrade"
    active_ws = websocket.WebSocketApp(socket_url, on_message=on_crypto_message)
    print(f"[STREAM] Kripto yayini basladi: {symbol.upper()}")
    active_ws.run_forever()


def stream_us_stock(symbol):
    global active_ws
    socket_url = f"wss://ws.finnhub.io?token={FINNHUB_API_KEY}"

    def on_open(ws):
        ws.send(f'{{"type":"subscribe","symbol":"{symbol.upper()}"}}')

    active_ws = websocket.WebSocketApp(socket_url, on_message=on_us_stock_message, on_open=on_open)
    print(f"[STREAM] Amerikan Borsasi yayini basladi: {symbol.upper()}")
    active_ws.run_forever()


def stream_bist(symbol):
    "
    print(f"[STREAM] BIST yayini (Simule/Gecikmeli) basladi: {symbol.upper()}")
    global active_ws
    active_ws = "REST_API_LOOP"

    while current_market == "BIST" and is_running:
        try:

            ticker = yf.Ticker(f"{symbol.upper()}.IS")
            data = ticker.history(period="1d", interval="1m")
            if not data.empty:
                price = float(data['Close'].iloc[-1])
                data_queue.put({'price': price, 'market': 'BIST', 'symbol': symbol.upper()})
            time.sleep(5)
        except Exception as e:
            print(f"[BIST ERROR] {e}")
            time.sleep(5)



def switch_market(market, symbol):
    global active_ws, current_market, current_symbol
    print(f"\n[SYSTEM] Yayincı degistiriliyor -> Hedef: {market} | {symbol}")

    current_market = market
    current_symbol = symbol


    if active_ws and isinstance(active_ws, websocket.WebSocketApp):
        active_ws.close()


    global kf
    kf = KalmanFilter1D()


    if market == "CRYPTO":
        threading.Thread(target=stream_crypto, args=(symbol,), daemon=True).start()
    elif market == "US_STOCK":
        threading.Thread(target=stream_us_stock, args=(symbol,), daemon=True).start()
    elif market == "BIST":
        threading.Thread(target=stream_bist, args=(symbol,), daemon=True).start()



def method_request_handler(method_request):

    global azure_client
    if method_request.name == "change_market":
        try:
            payload = method_request.payload
            new_market = payload.get("market")
            new_symbol = payload.get("symbol")

            switch_market(new_market, new_symbol)


            resp_payload = {"status": "success", "message": f"{new_market} - {new_symbol} gecisi basarili."}
            method_response = MethodResponse.create_from_method_request(method_request, 200, resp_payload)
            azure_client.send_method_response(method_response)
        except Exception as e:
            err_response = MethodResponse.create_from_method_request(method_request, 400, {"status": "error"})
            azure_client.send_method_response(err_response)



def process_data():
    last_sent_time = time.time()

    while is_running:
        try:
            data_packet = data_queue.get(timeout=1)
            raw_price = data_packet['price']
            sym = data_packet['symbol']
            mkt = data_packet['market']

            start_t = time.perf_counter_ns()
            filtered_price = kf.update(raw_price)
            latency_us = (time.perf_counter_ns() - start_t) / 1000.0

            print(
                f"[EDGE] [{mkt}-{sym}] Ham: {raw_price:.2f} | Saf: {filtered_price:.2f} | Gecikme: {latency_us:.2f} µs")


            if (time.time() - last_sent_time) >= 1.0:
                payload = json.dumps(
                    {"market": mkt, "symbol": sym, "filtered_price": filtered_price, "latency_us": latency_us})
                msg = Message(payload)
                msg.content_encoding = "utf-8"
                msg.content_type = "application/json"
                azure_client.send_message(msg)
                last_sent_time = time.time()

            data_queue.task_done()
        except queue.Empty:
            pass
        except Exception as e:
            print(f"Isleme Hatasi: {e}")


if __name__ == "__main__":
    print("[SYSTEM BOOT] Multi-Asset Edge Gateway Baslatiliyor...")


    global azure_client
    azure_client = IoTHubDeviceClient.create_from_connection_string(CONNECTION_STRING)
    azure_client.on_method_request_received = method_request_handler


    processor_thread = threading.Thread(target=process_data, daemon=True)
    processor_thread.start()


    switch_market("CRYPTO", "btcusdt")

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n[SYSTEM] Kapatiliyor...")
        is_running = False
        if active_ws and isinstance(active_ws, websocket.WebSocketApp):
            active_ws.close()
        azure_client.shutdown()