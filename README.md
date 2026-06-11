# Project #036: Real-Time Feature Engineering Core & Dynamic Order Flow Imbalance (OFI) Engine

A high-performance microstructural feature engineering layer developed in Python utilizing asynchronous network events to transform live L2 order book feeds into predictive streaming features.

This core tracks real-time **Order Flow Imbalance (OFI)** to measure immediate institutional supply/demand discrepancies across sub-second execution intervals.

---

## 🧮 Mathematical Signal Formulation

The engine monitors consecutive L2 order book update intervals ($t-1$ and $t$) to isolate changes in depth. Net accumulation or depletion curves are evaluated using the following step equations:

$$\Delta \text{Bid} = 
\begin{cases} 
\text{BidQty}_t & \text{if } \text{BidPrice}_t > \text{BidPrice}_{t-1} \\
\text{BidQty}_t - \text{BidQty}_{t-1} & \text{if } \text{BidPrice}_t = \text{BidPrice}_{t-1} \\
0 & \text{if } \text{BidPrice}_t < \text{BidPrice}_{t-1}
\end{cases}$$

$$\Delta \text{Ask} = 
\begin{cases} 
0 & \text{if } \text{AskPrice}_t > \text{AskPrice}_{t-1} \\
\text{AskQty}_t - \text{AskQty}_{t-1} & \text{if } \text{AskPrice}_t = \text{AskPrice}_{t-1} \\
\text{AskQty}_t & \text{if } \text{AskPrice}_t < \text{AskPrice}_{t-1}
\end{cases}$$

$$\text{OFI} = \Delta \text{Bid} - \Delta \text{Ask}$$

---

## ⚡ System Architecture Specs

* **Constant Time Complexity ($O(1)$)**: Utilizes optimized double-ended ring buffers (`collections.deque`) to retain rolling memory windows, bypassing linear resizing delays and preserving microsecond-level feature calculation speeds.
* **Microstructural Predictive Alpha**: Compresses multi-level order book depth data down to a unified, real-time volume momentum vector to expose hidden buy/sell pressure before it surfaces on standard candlestick charts.