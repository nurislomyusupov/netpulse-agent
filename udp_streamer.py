# udp_streamer.py

import json
import random
import socket
import threading
import time
from typing import Callable, Dict, Any

UDP_HOST = "127.0.0.1"
UDP_PORT = 5005


class UDPTelemetryReceiver:
    def __init__(self, host: str = UDP_HOST, port: int = UDP_PORT):
        self.host = host
        self.port = port
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind((self.host, self.port))
        self.sock.settimeout(0.5)
        self._running = False
        self._thread = None
        self.latest_metric: Dict[str, Any] = {}
        self.packets_received = 0
        self.lock = threading.Lock()

    def start(self, on_metric: Callable[[Dict[str, Any]], None] = None):
        self._running = True

        def _loop():
            while self._running:
                try:
                    data, addr = self.sock.recvfrom(4096)
                    payload = json.loads(data.decode("utf-8"))
                    payload["_sender"] = f"{addr[0]}:{addr[1]}"
                    with self.lock:
                        self.latest_metric = payload
                        self.packets_received += 1
                    if on_metric:
                        on_metric(payload)
                except socket.timeout:
                    continue
                except Exception as exc:
                    if self._running:
                        print(f"[UDP Receiver Error] {exc}")

        self._thread = threading.Thread(target=_loop, daemon=True)
        self._thread.start()

    def get_snapshot(self) -> Dict[str, Any]:
        with self.lock:
            return {
                "latest": dict(self.latest_metric),
                "packets_received": self.packets_received,
            }

    def stop(self):
        self._running = False
        if self._thread:
            self._thread.join(timeout=1.0)
        self.sock.close()


def run_udp_sender(
    host: str = UDP_HOST,
    port: int = UDP_PORT,
    interval: float = 0.5,
    spike_every: int = 8,
    stop_event: threading.Event = None,
):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    seq = 0
    try:
        while stop_event is None or not stop_event.is_set():
            seq += 1
            is_spike = (spike_every > 0) and (seq % spike_every == 0)
            metric = {
                "seq": seq,
                "ts": round(time.time(), 2),
                "latency_ms": round(random.uniform(95, 165) if is_spike else random.uniform(12, 35), 2),
                "jitter_ms": round(random.uniform(25, 55) if is_spike else random.uniform(1, 8), 2),
                "packet_loss_pct": round(random.uniform(4.0, 9.5) if is_spike else random.uniform(0.0, 1.2), 2),
                "spike_simulated": is_spike,
            }
            sock.sendto(json.dumps(metric).encode("utf-8"), (host, port))
            time.sleep(interval)
    finally:
        sock.close()


if __name__ == "__main__":
    print(f"Sending UDP telemetry to {UDP_HOST}:{UDP_PORT} (Ctrl+C to stop)...")
    try:
        run_udp_sender()
    except KeyboardInterrupt:
        print("\nUDP sender stopped.")