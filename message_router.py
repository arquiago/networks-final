import asyncio
import json
import logging
import time
from typing import Dict, Any, Callable, Optional
import protocol
from peer_connection import PeerConnection
from state import PeerState, PeerTable

logger = logging.getLogger("Router")

# Number of consecutive missed PONGs before triggering BYE
MAX_MISSED_PONGS = 3


class MessageRouter:
    def __init__(self, my_peer_id: str, peer_table: PeerTable):
        self.my_peer_id = my_peer_id
        self.my_namespace = my_peer_id.split('@')[1] if '@' in my_peer_id else ""
        self.peer_table = peer_table
        
        # Maps peer_id -> PeerConnection
        self.active_conns: Dict[str, PeerConnection] = {}
        
        # msg_id -> (timestamp, type) for tracking ACKs and PONGs
        self.pending_acks: Dict[str, float] = {}
        
        # peer_id -> consecutive missed PONG count
        self.missed_pongs: Dict[str, int] = {}
        
        # For callback to UI
        self.on_chat_message: Optional[Callable[[str, str, str, str], None]] = None  # src, dst, payload, type(SEND/PUB)
        self.on_bye_ok: Optional[Callable[[str], None]] = None  # callback(peer_id) when BYE_OK received

    async def handle_message(self, conn: PeerConnection, msg: dict):
        m_type = msg.get("type")
        if not m_type:
            return

        if m_type == "HELLO":
            peer_id = msg.get("peer_id")
            if peer_id:
                conn.peer_id = peer_id
                self.active_conns[peer_id] = conn
                self.missed_pongs[peer_id] = 0
                logger.info(f"Received HELLO from {peer_id}. Sending HELLO_OK.")
                await conn.send_raw(protocol.build_hello_ok(self.my_peer_id))
                
                # Update state
                parts = peer_id.split('@')
                if len(parts) == 2:
                    p = self.peer_table.get_peer(peer_id)
                    if p:
                        p.update_state(PeerState.CONNECTED)
                        p.writer = conn.writer

        elif m_type == "HELLO_OK":
            peer_id = msg.get("peer_id")
            if peer_id:
                conn.peer_id = peer_id
                self.active_conns[peer_id] = conn
                self.missed_pongs[peer_id] = 0
                logger.info(f"Received HELLO_OK from {peer_id}. Connection established.")
                # Update state
                p = self.peer_table.get_peer(peer_id)
                if p:
                    p.update_state(PeerState.CONNECTED)
                    p.writer = conn.writer

        elif m_type == "PING":
            msg_id = msg.get("msg_id")
            # Reply PONG echoing the same msg_id
            await conn.send_raw(protocol.build_pong(msg_id))
            
        elif m_type == "PONG":
            # PONG echoes the PING's msg_id, so we look it up directly
            msg_id = msg.get("msg_id")
            if msg_id and msg_id in self.pending_acks:
                rtt = (time.time() - self.pending_acks[msg_id]) * 1000
                del self.pending_acks[msg_id]
                logger.debug(f"PONG from {conn.peer_id} | RTT = {rtt:.2f} ms")
                # Reset missed PONG counter on successful response
                if conn.peer_id:
                    self.missed_pongs[conn.peer_id] = 0
                p = self.peer_table.get_peer(conn.peer_id)
                if p:
                    p.last_rtt_ms = rtt

        elif m_type == "SEND":
            src = msg.get("src")
            dst = msg.get("dst")
            msg_id = msg.get("msg_id")
            payload = msg.get("payload")
            require_ack = msg.get("require_ack", True)

            if dst == self.my_peer_id:
                if self.on_chat_message:
                    self.on_chat_message(src, dst, payload, "SEND")
                if require_ack and msg_id:
                    await conn.send_raw(protocol.build_ack(msg_id))

        elif m_type == "ACK":
            msg_id = msg.get("msg_id")
            if msg_id in self.pending_acks:
                del self.pending_acks[msg_id]
                logger.debug(f"Received ACK for msg_id={msg_id}")

        elif m_type == "PUB":
            src = msg.get("src")
            dst = msg.get("dst")
            payload = msg.get("payload")
            
            # Filter: only display PUBs addressed to our namespace or to broadcast
            if dst == "*" or dst == f"#{self.my_namespace}":
                if self.on_chat_message:
                    self.on_chat_message(src, dst, payload, "PUB")
            else:
                logger.debug(f"Ignoring PUB from {src} to {dst} (not in our namespace)")

        elif m_type == "BYE":
            src = msg.get("src")
            dst = msg.get("dst")
            reason = msg.get("reason", "")
            logger.info(f"Received BYE from {src}. Reason: {reason}")
            await conn.send_raw(protocol.build_bye_ok(self.my_peer_id, src))
            # Update peer state before closing
            if src:
                self._cleanup_peer(src)
            conn.close()

        elif m_type == "BYE_OK":
            src = msg.get("src")
            logger.info(f"Received BYE_OK from {src}. Closing connection.")
            if self.on_bye_ok and src:
                self.on_bye_ok(src)
            if src:
                self._cleanup_peer(src)
            conn.close()

    def _cleanup_peer(self, peer_id: str):
        """Remove peer from active connections and update state."""
        if peer_id in self.active_conns:
            del self.active_conns[peer_id]
        if peer_id in self.missed_pongs:
            del self.missed_pongs[peer_id]
        p = self.peer_table.get_peer(peer_id)
        if p:
            p.mark_disconnected()

    async def handle_disconnect(self, conn: PeerConnection):
        if conn.peer_id and conn.peer_id in self.active_conns:
            del self.active_conns[conn.peer_id]
            if conn.peer_id in self.missed_pongs:
                del self.missed_pongs[conn.peer_id]
            p = self.peer_table.get_peer(conn.peer_id)
            if p and p.state in (PeerState.CONNECTED, PeerState.CONNECTING):
                # Log disconnect and schedule reconnect
                logger.warning(f"Connection lost to {conn.peer_id}. Scheduling reconnect.")
                p.schedule_reconnect()

    async def send_unicast(self, dst_peer_id: str, payload: str):
        conn = self.active_conns.get(dst_peer_id)
        if not conn:
            logger.error(f"Cannot send message, {dst_peer_id} is not connected.")
            return

        msg_bytes, msg_id = protocol.build_send(self.my_peer_id, dst_peer_id, payload)
        await conn.send_raw(msg_bytes)
        
        self.pending_acks[msg_id] = time.time()
        asyncio.create_task(self._check_ack_timeout(msg_id, dst_peer_id))

    async def send_broadcast(self, namespace: str, payload: str):
        dst = f"#{namespace}" if namespace else "*"
        msg_bytes = protocol.build_pub(self.my_peer_id, dst, payload)
        
        targets = []
        if namespace:
            targets = [p for p in self.peer_table.get_connected_peers() if p.namespace == namespace]
        else:
            targets = self.peer_table.get_connected_peers()
            
        for peer in targets:
            conn = self.active_conns.get(peer.peer_id)
            if conn:
                await conn.send_raw(msg_bytes)

    async def _check_ack_timeout(self, msg_id: str, peer_id: str):
        await asyncio.sleep(5)
        if msg_id in self.pending_acks:
            del self.pending_acks[msg_id]
            logger.warning(f"Timeout: Did not receive ACK for message to {peer_id}")

    async def send_ping(self, peer_id: str):
        conn = self.active_conns.get(peer_id)
        if conn:
            msg_bytes = protocol.build_ping()
            # Extract msg_id from the built message to track RTT
            msg_id = json.loads(msg_bytes.decode('utf-8'))["msg_id"]
            self.pending_acks[msg_id] = time.time()
            await conn.send_raw(msg_bytes)
            
            # Timeout check for PING — if no PONG, increment missed counter
            async def _check_pong():
                await asyncio.sleep(5)
                if msg_id in self.pending_acks:
                    del self.pending_acks[msg_id]
                    # Increment missed PONG counter
                    count = self.missed_pongs.get(peer_id, 0) + 1
                    self.missed_pongs[peer_id] = count
                    logger.warning(f"PONG timeout for {peer_id} ({count}/{MAX_MISSED_PONGS})")
                    
                    if count >= MAX_MISSED_PONGS:
                        logger.error(f"Peer {peer_id} unresponsive after {MAX_MISSED_PONGS} missed PONGs. Marking as STALE.")
                        # Mark as STALE before disconnecting (spec requirement)
                        p = self.peer_table.get_peer(peer_id)
                        if p:
                            p.mark_stale()
                        await self.send_bye(peer_id)
                        # Force close if still connected
                        c = self.active_conns.get(peer_id)
                        if c:
                            c.close()
                        self._cleanup_peer(peer_id)
                        if p:
                            p.schedule_reconnect()
            asyncio.create_task(_check_pong())

    async def send_bye(self, peer_id: str):
        conn = self.active_conns.get(peer_id)
        if conn:
            msg_bytes = protocol.build_bye(self.my_peer_id, peer_id)
            await conn.send_raw(msg_bytes)
