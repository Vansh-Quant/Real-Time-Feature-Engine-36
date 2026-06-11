import asyncio
import websockets
import json
from collections import deque
import numpy as np

STREAM_URL = "wss://stream.binance.com:9443/ws/btcusdt@depth5@100ms"

class OrderFlowImbalanceEngine:
    def __init__(self, window_size=20):
        self.prev_best_bid_p = None
        self.prev_best_bid_q = None
        self.prev_best_ask_p = None
        self.prev_best_ask_q = None
        
        # High-speed rolling buffer to hold the historical alpha signal metrics
        self.ofi_signal_history = deque(maxlen=window_size)

    def calculate_ofi_delta(self, current_book):
        """Executes microstructural state-space math to capture order book liquidity imbalances."""
        target = current_book.get('data', current_book)
        
        # Extract immediate top-of-book L1 price and quantity targets from L2 payload
        best_bid_p = float(target['bids'][0][0])
        best_bid_q = float(target['bids'][0][1])
        best_ask_p = float(target['asks'][0][0])
        best_ask_q = float(target['asks'][0][1])

        # Handle the initialization frame step gracefully
        if self.prev_best_bid_p == None:
            self.prev_best_bid_p, self.prev_best_bid_q = best_bid_p, best_bid_q
            self.prev_best_ask_p, self.prev_best_ask_q = best_ask_p, best_ask_q
            return 0.0

        # --- MICROSTRUCTURAL STATE MATRIX MATH ---
        # Calculate Bid Side changes
        if best_bid_p > self.prev_best_bid_p:
            delta_bid = best_bid_q
        elif best_bid_p == self.prev_best_bid_p:
            delta_bid = best_bid_q - self.prev_best_bid_q
        else:
            delta_bid = 0.0

        # Calculate Ask Side changes
        if best_ask_p > self.prev_best_ask_p:
            delta_ask = 0.0
        elif best_ask_p == self.prev_best_ask_p:
            delta_ask = best_ask_q - self.prev_best_ask_q
        else:
            delta_ask = best_ask_q

        # Compute net dynamic Order Flow Imbalance (OFI)
        ofi_signal = delta_bid - delta_ask
        self.ofi_signal_history.append(ofi_signal)

        # Cache variables for the next incoming microsecond cycle state check
        self.prev_best_bid_p, self.prev_best_bid_q = best_bid_p, best_bid_q
        self.prev_best_ask_p, self.prev_best_ask_q = best_ask_p, best_ask_q

        return ofi_signal

    def get_normalized_pressure_score(self):
        """Returns a moving average trend score of liquidity momentum across the memory buffer."""
        if not self.ofi_signal_history:
            return 0.0
        return float(np.mean(self.ofi_signal_history))


async def run_feature_pipeline():
    ofi_engine = OrderFlowImbalanceEngine(window_size=15)
    print(f"[INIT] Launching Real-Time Microstructural Feature Engineering Core...")

    async with websockets.connect(STREAM_URL) as ws:
        print("[NETWORKING] Connected to Live Exchange Matching Center Stream.\n")
        
        packet_count = 0
        while packet_count < 25:
            raw_message = await ws.recv()
            packet_data = json.loads(raw_message)
            
            # Feed raw live networking packets straight into feature math components
            instant_ofi = ofi_engine.calculate_ofi_delta(packet_data)
            smoothed_momentum = ofi_engine.get_normalized_pressure_score()
            
            # Pull immediate context vectors for console profiling
            target = packet_data.get('data', packet_data)
            mid_p = (float(target['bids'][0][0]) + float(target['asks'][0][0])) / 2.0
            
            print("\033[H\033[J", end="")
            print("="*65)
            print(f" INTERMEDIATE SIGNAL ENGINE CORE: DYNAMIC FEATURE DEPLOYMENT")
            print("="*65)
            print(f"  Asset Ticker Targets      : BTCUSDT")
            print(f"  Current Spot Mid Price    : ${mid_p:.2f}")
            print(f"  -------------------------------------------------------------")
            print(f"  MICROSTRUCTURAL ALPHA SIGNALS:")
            print(f"    * Instant OFI Delta     : {instant_ofi:+.4f} BTC")
            print(f"    * Rolling Momentum (15 Frame) : {smoothed_momentum:+.4f} BTC")
            print(f"  -------------------------------------------------------------")
            
            # Interpret the predictive imbalance signal output live
            if smoothed_momentum > 0.1:
                print(" >>> SIGNAL PREDICTION STATUS: BUY PREFERENTIAL (Aggressive Bid Depth Accumulation)")
            elif smoothed_momentum < -0.1:
                print(" >>> SIGNAL PREDICTION STATUS: SELL PREFERENTIAL (Aggressive Ask Depth Accumulation)")
            else:
                print(" >>> SIGNAL PREDICTION STATUS: NEUTRAL SPREAD BOUND")
            print("="*65 + "\n")
            
            packet_count += 1
            await asyncio.sleep(0.001)

if __name__ == "__main__":
    asyncio.run(run_feature_pipeline())