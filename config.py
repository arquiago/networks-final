import json
import os
import uuid
import random

CONFIG_FILE = "config.json"

# Stable defaults — no randomization at import time
DEFAULT_CONFIG = {
    "rdv_ip": "45.171.101.167",
    "rdv_port": 8080,
    "peer_namespace": "UnB",
    "peer_name": None,       # Generated once in load_config if missing
    "listen_port": None,     # Generated once in load_config if missing
    "max_reconnect_attempts": 5,
    "ping_interval": 30,
    "discover_interval": 60,
    "log_level": "INFO"
}

class Config:
    def __init__(self, data: dict):
        self.rdv_ip = data.get("rdv_ip", DEFAULT_CONFIG["rdv_ip"])
        self.rdv_port = data.get("rdv_port", DEFAULT_CONFIG["rdv_port"])
        self.peer_namespace = data.get("peer_namespace", DEFAULT_CONFIG["peer_namespace"])
        self.peer_name = data.get("peer_name") or f"peer_{random.randint(1000, 9999)}"
        self.listen_port = data.get("listen_port") or random.randint(10000, 60000)
        self.max_reconnect_attempts = data.get("max_reconnect_attempts", DEFAULT_CONFIG["max_reconnect_attempts"])
        self.ping_interval = data.get("ping_interval", DEFAULT_CONFIG["ping_interval"])
        self.discover_interval = data.get("discover_interval", DEFAULT_CONFIG["discover_interval"])
        self.log_level = data.get("log_level", DEFAULT_CONFIG["log_level"])
        self.log_file = data.get("log_file", None)  # Optional: path to detailed log file

    @property
    def peer_id(self):
        return f"{self.peer_name}@{self.peer_namespace}"

    def to_dict(self) -> dict:
        """Serialize config to dict for persistence."""
        return {
            "rdv_ip": self.rdv_ip,
            "rdv_port": self.rdv_port,
            "peer_namespace": self.peer_namespace,
            "peer_name": self.peer_name,
            "listen_port": self.listen_port,
            "max_reconnect_attempts": self.max_reconnect_attempts,
            "ping_interval": self.ping_interval,
            "discover_interval": self.discover_interval,
            "log_level": self.log_level
        }

def load_config(filepath=CONFIG_FILE) -> Config:
    if not os.path.exists(filepath):
        print(f"[{__name__}] '{filepath}' not found, generating default config...")
        # Create config with generated random values
        config = Config(DEFAULT_CONFIG)
        # Persist so the same identity is reused on next run
        with open(filepath, 'w', encoding='utf-8') as f:
            json.dump(config.to_dict(), f, indent=4)
        return config
    
    with open(filepath, 'r', encoding='utf-8') as f:
        try:
            data = json.load(f)
            return Config(data)
        except json.JSONDecodeError:
            print(f"[{__name__}] Error decoding '{filepath}'. Using defaults.")
            return Config(DEFAULT_CONFIG)

