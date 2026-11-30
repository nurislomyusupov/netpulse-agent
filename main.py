# main.py

import os
import threading
import time
from agent import NetPulseAgent
from tcp_alerts import TCPAlertServer
from udp_streamer import UDPTelemetryReceiver, run_udp_sender, UDP_HOST, UDP_PORT


def render_dashboard(udp_rx: UDPTelemetryReceiver, tcp_srv: TCPAlertServer, agent: NetPulseAgent, last_decision: dict):
    snap = udp_rx.get_snapshot()
    latest = snap.get("latest", {})
    recent_alerts = tcp_srv.get_recent_alerts(limit=3)

    os.system("cls" if os.name == "nt" else "clear")
    print("=" * 72)
    print("  NETPULSE AGENT — TCP / UDP + AGENTIC AI LIVE MONITOR")
    print("=" * 72)
    print(f"  UDP Stream (SOCK_DGRAM) : {UDP_HOST}:{UDP_PORT} | Pkts Recv: {snap['packets_received']}")
    if latest:
        print(
            f"  Latest UDP Metric       : seq={latest.get('seq')} | "
            f"lat={latest.get('latency_ms')}ms | jit={latest.get('jitter_ms')}ms | "
            f"loss={latest.get('packet_loss_pct')}%"
        )
    print("-" * 72)
    print(
        f"  Agent Loop (O->D->A)    : State={last_decision.get('state', 'INIT')} | "
        f"LatThresh={agent.policy.latency_threshold_ms}ms | LossThresh={agent.policy.loss_threshold_pct}%"
    )
    print(f"  Diagnosis               : {last_decision.get('diagnosis', 'Waiting for first datagram...')}")
    print(f"  Action                  : {last_decision.get('action', 'NONE')}")
    if last_decision.get("ai_note"):
        print(f"  Agent Note              : {last_decision.get('ai_note')}")
    print("-" * 72)
    print(f"  TCP Alert Channel (SOCK_STREAM) : Total Reliable ACKs Logged = {len(tcp_srv.alerts_log)}")
    for a in recent_alerts:
        print(f"    [{a.get('id')}] seq={a.get('seq')} {a.get('severity')} -> {a.get('diagnosis')}")
    print("=" * 72)
    print("  Press Ctrl+C to stop all sockets and exit cleanly.")


def main():
    stop_event = threading.Event()
    tcp_server = TCPAlertServer()
    udp_receiver = UDPTelemetryReceiver()
    agent = NetPulseAgent()

    last_decision = {"state": "STARTING", "diagnosis": "Initializing sockets...", "action": "NONE"}
    state_lock = threading.Lock()

    def on_udp_metric(metric: dict):
        nonlocal last_decision
        decision = agent.step(metric)
        with state_lock:
            last_decision = decision

    tcp_server.start()
    udp_receiver.start(on_metric=on_udp_metric)

    sender_thread = threading.Thread(
        target=run_udp_sender,
        kwargs={"interval": 0.7, "spike_every": 5, "stop_event": stop_event},
        daemon=True,
    )
    sender_thread.start()

    try:
        while not stop_event.is_set():
            with state_lock:
                snap_decision = dict(last_decision)
            render_dashboard(udp_receiver, tcp_server, agent, snap_decision)
            time.sleep(0.7)
    except KeyboardInterrupt:
        print("\nShutting down NetPulse Agent...")
    finally:
        stop_event.set()
        sender_thread.join(timeout=1.0)
        udp_receiver.stop()
        tcp_server.stop()
        print("Clean shutdown complete.")


if __name__ == "__main__":
    main()