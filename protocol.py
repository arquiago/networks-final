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

import re
from typing import Tuple, Any

ISO_TIMESTAMP_REGEX = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$")

def is_valid_peer_id(peer_id: Any) -> bool:
    if not isinstance(peer_id, str):
        return False
    parts = peer_id.split('@')
    return len(parts) == 2 and all(len(p) > 0 for p in parts)

def validate_message(msg: Any) -> Tuple[bool, str]:
    if not isinstance(msg, dict):
        return False, "Message is not a JSON object/dictionary"
    
    m_type = msg.get("type")
    if not isinstance(m_type, str):
        return False, "Missing or invalid 'type' field"
    
    # Common validation helpers
    def check_str(field_name: str, required: bool = True) -> Tuple[bool, str]:
        val = msg.get(field_name)
        if val is None:
            if required:
                return False, f"Missing required field '{field_name}'"
            return True, ""
        if not isinstance(val, str):
            return False, f"Field '{field_name}' must be a string"
        if required and not val:
            return False, f"Field '{field_name}' cannot be empty"
        return True, ""

    def check_bool(field_name: str, required: bool = True) -> Tuple[bool, str]:
        val = msg.get(field_name)
        if val is None:
            if required:
                return False, f"Missing required field '{field_name}'"
            return True, ""
        if not isinstance(val, bool):
            return False, f"Field '{field_name}' must be a boolean"
        return True, ""

    def check_peer_id(field_name: str, required: bool = True) -> Tuple[bool, str]:
        val = msg.get(field_name)
        if val is None:
            if required:
                return False, f"Missing required field '{field_name}'"
            return True, ""
        if not is_valid_peer_id(val):
            return False, f"Field '{field_name}' must be a valid peer ID (format: name@namespace)"
        return True, ""

    def check_timestamp(field_name: str, required: bool = True) -> Tuple[bool, str]:
        val = msg.get(field_name)
        if val is None:
            if required:
                return False, f"Missing required field '{field_name}'"
            return True, ""
        if not isinstance(val, str) or not ISO_TIMESTAMP_REGEX.match(val):
            return False, f"Field '{field_name}' must be a valid ISO-8601 UTC timestamp (YYYY-MM-DDTHH:MM:SSZ)"
        return True, ""

    if m_type == "HELLO" or m_type == "HELLO_OK":
        ok, err = check_peer_id("peer_id")
        if not ok: return False, err
        ok, err = check_str("version")
        if not ok: return False, err
        
        if "features" in msg:
            features = msg["features"]
            if not isinstance(features, list):
                return False, "Field 'features' must be a list"
            for f in features:
                if not isinstance(f, str):
                    return False, "All elements in 'features' must be strings"
        return True, ""

    elif m_type == "PING" or m_type == "PONG":
        ok, err = check_str("msg_id")
        if not ok: return False, err
        ok, err = check_timestamp("timestamp")
        if not ok: return False, err
        return True, ""

    elif m_type == "SEND":
        ok, err = check_str("msg_id")
        if not ok: return False, err
        ok, err = check_peer_id("src")
        if not ok: return False, err
        ok, err = check_peer_id("dst")
        if not ok: return False, err
        ok, err = check_str("payload")
        if not ok: return False, err
        ok, err = check_bool("require_ack", required=False)
        if not ok: return False, err
        return True, ""

    elif m_type == "ACK":
        ok, err = check_str("msg_id")
        if not ok: return False, err
        ok, err = check_timestamp("timestamp")
        if not ok: return False, err
        return True, ""

    elif m_type == "PUB":
        ok, err = check_str("msg_id")
        if not ok: return False, err
        ok, err = check_peer_id("src")
        if not ok: return False, err
        ok, err = check_str("payload")
        if not ok: return False, err
        
        dst = msg.get("dst")
        if not isinstance(dst, str):
            return False, "Field 'dst' must be a string"
        if dst != "*" and not (dst.startswith("#") and len(dst) > 1):
            return False, "Field 'dst' must be '*' or a non-empty '#namespace'"
        
        ok, err = check_bool("require_ack", required=False)
        if not ok: return False, err
        return True, ""

    elif m_type == "BYE":
        ok, err = check_str("msg_id")
        if not ok: return False, err
        ok, err = check_peer_id("src")
        if not ok: return False, err
        ok, err = check_peer_id("dst")
        if not ok: return False, err
        ok, err = check_str("reason", required=False)
        if not ok: return False, err
        return True, ""

    elif m_type == "BYE_OK":
        ok, err = check_str("msg_id")
        if not ok: return False, err
        ok, err = check_peer_id("src")
        if not ok: return False, err
        ok, err = check_peer_id("dst")
        if not ok: return False, err
        return True, ""

    else:
        return False, f"Unknown message type '{m_type}'"

