import asyncio
import logging
from config import Config
from rendezvous_connection import RendezvousClient
from state import PeerTable, PeerState
from message_router import MessageRouter
from peer_connection import PeerConnection
from keep_alive import keep_alive_loop
from cli import CLI
import protocol

logger = logging.getLogger("P2PClient")

# Re-register at half the TTL to prevent expiry
DEFAULT_TTL = 7200
RE_REGISTER_FACTOR = 0.5


class P2PClient:
    def __init__(self, config: Config):
        self.config = config
        self.peer_table = PeerTable()
        self.router = MessageRouter(self.config.peer_id, self.peer_table)
        
        # Connect router callback to print UI
        def on_chat(src, dst, payload, mtype):
            if mtype == "SEND":
                print(f"\n[DM from {src}]: {payload}")
            else:
                print(f"\n[{dst} from {src}]: {payload}")
        self.router.on_chat_message = on_chat

        # Connect BYE_OK callback so shutdown can await confirmation
        def on_bye_ok(peer_id):
            event = self._bye_ok_events.get(peer_id)
            if event:
                event.set()
        self.router.on_bye_ok = on_bye_ok

        self.rdv = RendezvousClient(
            self.config.rdv_ip, 
            self.config.rdv_port, 
            self.config.peer_name, 
            self.config.peer_namespace,
            self.config.listen_port
        )
        
        self.server = None
        self.background_tasks = []
        self._bye_ok_events: dict[str, asyncio.Event] = {}

    async def start(self):
        # 1. Start Server for Inbound
        self.server = await asyncio.start_server(
            self._handle_inbound, '0.0.0.0', self.config.listen_port)
        
        logger.info(f"Listening for P2P connections on {self.config.listen_port}")

        # 2. Register on Rendezvous
        reg_ok = await self.rdv.register(ttl=DEFAULT_TTL)
        if not reg_ok:
            logger.error("Could not register on rendezvous. Exiting...")
            return

        # 3. Discover and Connect initially
        await self.discover_and_connect()

        # 4. Start keep alive loop
        ka_task = asyncio.create_task(keep_alive_loop(self.router, self.config.ping_interval))
        self.background_tasks.append(ka_task)

        # 5. Start periodic discover & reconnect loop
        recon_task = asyncio.create_task(self._periodic_reconnect(self.config.discover_interval))
        self.background_tasks.append(recon_task)

        # 6. Start periodic re-registration to prevent TTL expiry
        re_register_interval = int(DEFAULT_TTL * RE_REGISTER_FACTOR)
        rereg_task = asyncio.create_task(self._periodic_re_register(re_register_interval))
        self.background_tasks.append(rereg_task)

        # 7. Start CLI
        cli = CLI(self)
        await cli.run()

    async def _periodic_reconnect(self, interval: int):
        while True:
            await asyncio.sleep(interval)
            await self.discover_and_connect()

    async def _periodic_re_register(self, interval: int):
        """Re-registers with the Rendezvous server periodically to prevent TTL expiry."""
        while True:
            await asyncio.sleep(interval)
            logger.info("Re-registering on Rendezvous to refresh TTL...")
            ok = await self.rdv.register(ttl=DEFAULT_TTL)
            if ok:
                logger.info("Re-registration successful.")
            else:
                logger.error("Re-registration failed! Peer may become invisible.")

    async def discover_and_connect(self):
        peers_data = await self.rdv.discover()
        for pdata in peers_data:
            pid = f"{pdata['name']}@{pdata['namespace']}"
            if pid == self.config.peer_id:
                continue  # Skip self
            
            p = self.peer_table.add_or_update_peer(
                pdata['ip'], pdata['port'], pdata['name'], pdata['namespace']
            )

            # If already connected via inbound connection, link state
            if pid in self.router.active_conns:
                p.update_state(PeerState.CONNECTED)
                p.writer = self.router.active_conns[pid].writer

            # Try to connect if disconnected and backoff allows, or if stale
            if p.state in (PeerState.DISCONNECTED, PeerState.STALE) and p.can_reconnect():
                if p.reconnect_attempts < self.config.max_reconnect_attempts:
                    asyncio.create_task(self._connect_outbound(p))
                else:
                    logger.debug(f"Max reconnect attempts reached for {pid}")

    async def _connect_outbound(self, peer):
        peer.update_state(PeerState.CONNECTING)
        logger.debug(f"Attempting to connect to {peer.peer_id} at {peer.ip}:{peer.port}")
        try:
            reader, writer = await asyncio.open_connection(peer.ip, peer.port)
            conn = PeerConnection(reader, writer, self.router, is_outbound=True)
            
            # Send HELLO immediately
            await conn.send_raw(protocol.build_hello(self.config.peer_id))
            
            # Start read loop
            asyncio.create_task(conn.read_loop())
        except Exception as e:
            logger.warning(f"Failed to connect to {peer.peer_id}: {e}")
            peer.schedule_reconnect()

    async def _handle_inbound(self, reader, writer):
        addr = writer.get_extra_info('peername')
        logger.info(f"Incoming connection from {addr}")
        conn = PeerConnection(reader, writer, self.router, is_outbound=False)
        # We don't know the peer_id yet, the router will set it when HELLO is received
        asyncio.create_task(conn.read_loop())

    async def shutdown(self):
        logger.info("Shutting down...")
        
        # Cancel background tasks
        for task in self.background_tasks:
            task.cancel()
        
        # Send BYE to everyone and wait for BYE_OK with timeout
        bye_tasks = []
        for pid in list(self.router.active_conns.keys()):
            bye_tasks.append(self._send_bye_and_wait(pid))
        
        if bye_tasks:
            await asyncio.gather(*bye_tasks, return_exceptions=True)
            
        if self.server:
            self.server.close()
            await self.server.wait_closed()
            
        await self.rdv.unregister()

    async def _send_bye_and_wait(self, peer_id: str):
        """Send BYE and wait for BYE_OK with a timeout using asyncio.Event."""
        event = asyncio.Event()
        self._bye_ok_events[peer_id] = event
        await self.router.send_bye(peer_id)
        try:
            await asyncio.wait_for(event.wait(), timeout=3.0)
            logger.debug(f"Received BYE_OK from {peer_id}")
        except asyncio.TimeoutError:
            logger.debug(f"BYE_OK timeout for {peer_id}")
        finally:
            self._bye_ok_events.pop(peer_id, None)
