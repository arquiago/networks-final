import json
import uuid
from datetime import datetime, timezone
from typing import Tuple

MAX_MESSAGE_SIZE = 32768  # 32 KiB

def generate_msg_id() -> str:
    return str(uuid.uuid4())

def get_iso_timestamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

def parse_message(line: bytes) -> dict:
    """Parses a newline-terminated JSON bytes message into a dictionary."""
    if not line:
        return {}
    try:
        return json.loads(line.decode('utf-8').strip())
    except Exception:
        return {}

def build_message(payload: dict) -> bytes:
    """Serializes a dictionary into a newline-terminated JSON bytes message."""
    payload["ttl"] = 1
    data = (json.dumps(payload) + "\n").encode('utf-8')
    if len(data) > MAX_MESSAGE_SIZE:
        raise ValueError(f"Message exceeds maximum size of {MAX_MESSAGE_SIZE} bytes ({len(data)} bytes)")
    return data

def build_hello(peer_id: str) -> bytes:
    return build_message({
        "type": "HELLO",
        "peer_id": peer_id,
        "version": "1.0",
        "features": ["ack", "metrics"]
    })

def build_hello_ok(peer_id: str) -> bytes:
    return build_message({
        "type": "HELLO_OK",
        "peer_id": peer_id,
        "version": "1.0",
        "features": ["ack", "metrics"]
    })

def build_ping() -> bytes:
    return build_message({
        "type": "PING",
        "msg_id": generate_msg_id(),
        "timestamp": get_iso_timestamp()
    })

def build_pong(msg_id: str) -> bytes:
    """Builds a PONG response, echoing the PING's msg_id for RTT tracking."""
    return build_message({
        "type": "PONG",
        "msg_id": msg_id,
        "timestamp": get_iso_timestamp()
    })

def build_send(src: str, dst: str, payload: str, require_ack: bool = True) -> Tuple[bytes, str]:
    msg_id = generate_msg_id()
    msg = build_message({
        "type": "SEND",
        "msg_id": msg_id,
        "src": src,
        "dst": dst,
        "payload": payload,
        "require_ack": require_ack
    })
    return msg, msg_id

def build_ack(msg_id: str) -> bytes:
    return build_message({
        "type": "ACK",
        "msg_id": msg_id,
        "timestamp": get_iso_timestamp()
    })

def build_pub(src: str, dst: str, payload: str) -> bytes:
    return build_message({
        "type": "PUB",
        "msg_id": generate_msg_id(),
        "src": src,
        "dst": dst,
        "payload": payload,
        "require_ack": False
    })

def build_bye(src: str, dst: str, reason: str = "Encerrando sessão") -> bytes:
    return build_message({
        "type": "BYE",
        "msg_id": generate_msg_id(),
        "src": src,
        "dst": dst,
        "reason": reason
    })

def build_bye_ok(src: str, dst: str) -> bytes:
    return build_message({
        "type": "BYE_OK",
        "msg_id": generate_msg_id(),
        "src": src,
        "dst": dst
    })
