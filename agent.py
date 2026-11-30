# agent.py

import json
import os
import time
import urllib.request
from dataclasses import dataclass, field
from typing import Dict, Any, List

from tcp_alerts import send_tcp_alert


@dataclass
class AgentPolicy:
    latency_threshold_ms: float = 80.0
    loss_threshold_pct: float = 3.5
    consecutive_anomalies: int = 0
    actions_taken: List[str] = field(default_factory=list)


class NetPulseAgent:
    def __init__(self, policy: AgentPolicy = None):
        self.policy = policy or AgentPolicy()
        self.alert_counter = 0

    def _call_optional_llm(self, prompt: str) -> str:
        api_key = os.getenv("OPENAI_API_KEY")
        if not api_key:
            return ""
        try:
            body = json.dumps({
                "model": os.getenv("NETPULSE_MODEL", "gpt-4o-mini"),
                "messages": [
                    {"role": "system", "content": "You are a concise network reliability agent. Give a 1-sentence root-cause hypothesis and remediation action."},
                    {"role": "user", "content": prompt},
                ],
                "max_tokens": 90,
                "temperature": 0.2,
            }).encode("utf-8")
            req = urllib.request.Request(
                "https://api.openai.com/v1/chat/completions",
                data=body,
                headers={
                    "Content-Type": "application/json",
                    "Authorization": f"Bearer {api_key}",
                },
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=4) as resp:
                data = json.loads(resp.read().decode("utf-8"))
                return data["choices"][0]["message"]["content"].strip()
        except Exception:
            return ""

    def step(self, metric: Dict[str, Any]) -> Dict[str, Any]:
        # 1. OBSERVE
        latency = float(metric.get("latency_ms", 0.0))
        jitter = float(metric.get("jitter_ms", 0.0))
        loss = float(metric.get("packet_loss_pct", 0.0))
        seq = metric.get("seq", 0)

        # 2. DIAGNOSE
        issues = []
        if latency > self.policy.latency_threshold_ms:
            issues.append(f"HIGH_LATENCY ({latency}ms > {self.policy.latency_threshold_ms}ms)")
        if loss > self.policy.loss_threshold_pct:
            issues.append(f"PACKET_LOSS ({loss}% > {self.policy.loss_threshold_pct}%)")

        if not issues:
            self.policy.consecutive_anomalies = 0
            return {
                "seq": seq,
                "state": "HEALTHY",
                "diagnosis": f"Normal UDP stream (lat={latency}ms, jit={jitter}ms, loss={loss}%)",
                "action": "NONE",
                "tcp_ack": None,
            }

        self.policy.consecutive_anomalies += 1
        diagnosis_text = "; ".join(issues)
        llm_note = self._call_optional_llm(
            f"Seq {seq}: {diagnosis_text}, jitter={jitter}ms, consecutive={self.policy.consecutive_anomalies}"
        )

        # 3. ACT (Autonomous policy adaptation + reliable TCP alert dispatch)
        if self.policy.consecutive_anomalies >= 2:
            self.policy.latency_threshold_ms = round(self.policy.latency_threshold_ms + 10.0, 1)
            action_desc = f"ADAPT_THRESHOLD -> latency_limit={self.policy.latency_threshold_ms}ms & DISPATCH_TCP_ALERT"
        else:
            action_desc = "DISPATCH_TCP_ALERT"

        self.alert_counter += 1
        alert_msg = {
            "id": f"ALT-{self.alert_counter:04d}",
            "ts": round(time.time(), 2),
            "seq": seq,
            "severity": "WARNING" if self.policy.consecutive_anomalies == 1 else "CRITICAL",
            "diagnosis": diagnosis_text,
            "ai_note": llm_note or "Heuristic triage: transient congestion on UDP path; verify queue/jitter.",
            "action": action_desc,
        }

        try:
            tcp_resp = send_tcp_alert(alert_msg)
        except Exception as exc:
            tcp_resp = {"status": "TCP_ERR", "error": str(exc)}

        self.policy.actions_taken.append(f"#{self.alert_counter} seq={seq}: {action_desc} [{tcp_resp.get('status')}]")
        return {
            "seq": seq,
            "state": "ACTION_TAKEN",
            "diagnosis": diagnosis_text,
            "action": action_desc,
            "tcp_ack": tcp_resp,
            "ai_note": alert_msg["ai_note"],
        }