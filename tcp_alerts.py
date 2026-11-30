# tcp_alerts.py

import json
import socket
import threading
from typing import Dict, Any, List

TCP_HOST = "127.0.0.1"
TCP_PORT = 5006


class TCPAlertServer:
    def __init__(self, host: str = TCP_HOST, port: int = TCP_PORT):
        self.host = host
        self.port = port
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind((self.host, self.port))
        self.sock.listen(10)
        self.sock.settimeout(0.5)
        self._running = False
        self._thread = None
        self.alerts_log: List[Dict[str, Any]] = []
        self.lock = threading.Lock()

    def start(self):
        self._running = True

        def _handle_client(conn: socket.socket, addr):
            with conn:
                buffer = b""
                while self._running:
                    chunk = conn.recv(4096)
                    if not chunk:
                        break
                    buffer += chunk
                    while b"\n" in buffer:
                        line, buffer = buffer.split(b"\n", 1)
                        if not line.strip():
                            continue
                        msg = json.loads(line.decode("utf-8"))
                        msg["_client"] = f"{addr[0]}:{addr[1]}"
                        with self.lock:
                            self.alerts_log.append(msg)
                        ack = json.dumps({"status": "ACK", "alert_id": msg.get("id", "unknown")}) + "\n"
                        conn.sendall(ack.encode("utf-8"))

        def _accept_loop():
            while self._running:
                try:
                    conn, addr = self.sock.accept()
                    threading.Thread(target=_handle_client, args=(conn, addr), daemon=True).start()
                except socket.timeout:
                    continue
                except Exception as exc:
                    if self._running:
                        print(f"[TCP Server Error] {exc}")

        self._thread = threading.Thread(target=_accept_loop, daemon=True)
        self._thread.start()

    def get_recent_alerts(self, limit: int = 5) -> List[Dict[str, Any]]:
        with self.lock:
            return list(self.alerts_log[-limit:])

    def stop(self):
        self._running = False
        if self._thread:
            self._thread.join(timeout=1.0)
        self.sock.close()


def send_tcp_alert(alert_payload: Dict[str, Any], host: str = TCP_HOST, port: int = TCP_PORT, timeout: float = 3.0) -> Dict[str, Any]:
    with socket.create_connection((host, port), timeout=timeout) as sock:
        raw = (json.dumps(alert_payload) + "\n").encode("utf-8")
        sock.sendall(raw)
        resp = sock.makefile("r", encoding="utf-8").readline()
        return json.loads(resp) if resp else {"status": "NO_ACK"}