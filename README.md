# NetPulse Agent (TCP + UDP + Agentic AI)

A lightweight network telemetry and autonomous triage tool built with Python's standard library for **Assignment No. 4**.

## How It Works
- **UDP Telemetry (`udp_streamer.py`):** Uses `SOCK_DGRAM` to stream simulated real-time network metrics (latency, jitter, packet loss) with low overhead and no connection setup.
- **TCP Alert & ACK Channel (`tcp_alerts.py`):** Uses `SOCK_STREAM` for connection-oriented, reliable delivery of threshold alerts and explicit `ACK` responses.
- **Agentic AI Triage Loop (`agent.py`):** Runs an `Observe -> Diagnose -> Act` loop that detects anomalies, adapts latency thresholds, dispatches reliable TCP alerts, and optionally queries an LLM when `OPENAI_API_KEY` is configured.

## Run Locally
```bash
python main.py
