import time
from enum import Enum
from typing import Dict, List, Optional
import asyncio

class PeerState(Enum):
    DISCONNECTED = "DISCONNECTED"
    CONNECTING = "CONNECTING"
    CONNECTED = "CONNECTED"
    STALE = "STALE"

class PeerInfo:
    def __init__(self, ip: str, port: int, name: str, namespace: str):
        self.ip = ip
        self.port = port
        self.name = name
        self.namespace = namespace
        self.peer_id = f"{name}@{namespace}"
        
        self.state = PeerState.DISCONNECTED
        self.reconnect_attempts = 0
        self.last_rtt_ms: Optional[float] = None
        self.next_reconnect_time: float = 0.0

        # Writer for asyncio (if connected)
        self.writer: Optional[asyncio.StreamWriter] = None

    def update_state(self, new_state: PeerState):
        self.state = new_state
        if new_state == PeerState.CONNECTED:
            self.reconnect_attempts = 0

    def mark_stale(self):
        self.state = PeerState.STALE
        self.writer = None

    def mark_disconnected(self):
        self.state = PeerState.DISCONNECTED
        self.writer = None

    def schedule_reconnect(self):
        # Exponential backoff: 2^attempts seconds, capped at say, 60s
        self.reconnect_attempts += 1
        backoff = min(2 ** self.reconnect_attempts, 60)
        self.next_reconnect_time = time.time() + backoff
        self.state = PeerState.DISCONNECTED
        self.writer = None

    def can_reconnect(self) -> bool:
        if self.state in (PeerState.CONNECTED, PeerState.CONNECTING):
            return False
        return time.time() >= self.next_reconnect_time

    def __repr__(self):
        return f"<PeerInfo {self.peer_id} {self.ip}:{self.port} state={self.state.name}>"

class PeerTable:
    def __init__(self):
        # peer_id -> PeerInfo
        self.peers: Dict[str, PeerInfo] = {}

    def get_peer(self, peer_id: str) -> Optional[PeerInfo]:
        return self.peers.get(peer_id)
    
    def get_all_peers(self) -> List[PeerInfo]:
        return list(self.peers.values())
    
    def get_namespace_peers(self, namespace: str) -> List[PeerInfo]:
        return [p for p in self.peers.values() if p.namespace == namespace]

    def get_connected_peers(self) -> List[PeerInfo]:
        return [p for p in self.peers.values() if p.state == PeerState.CONNECTED]

    def add_or_update_peer(self, ip: str, port: int, name: str, namespace: str) -> PeerInfo:
        peer_id = f"{name}@{namespace}"
        if peer_id not in self.peers:
            self.peers[peer_id] = PeerInfo(ip, port, name, namespace)
        else:
            p = self.peers[peer_id]
            # Update IP and port in case they changed
            p.ip = ip
            p.port = port
        return self.peers[peer_id]

    def remove_peer(self, peer_id: str):
        if peer_id in self.peers:
            del self.peers[peer_id]
