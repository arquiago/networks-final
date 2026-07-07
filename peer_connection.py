import asyncio
import logging
import time
from typing import Callable, Coroutine
import protocol
from protocol import MAX_MESSAGE_SIZE

logger = logging.getLogger("PeerConn")

class PeerConnection:
    """Manages the socket and reads lines in a loop, passing them to a router."""
    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, router, is_outbound: bool):
        self.reader = reader
        self.writer = writer
        self.router = router
        self.is_outbound = is_outbound
        
        # Remote peer info if known
        self.peer_id = None
        self.running = True

    async def send_raw(self, data: bytes):
        try:
            self.writer.write(data)
            await self.writer.drain()
        except Exception as e:
            logger.error(f"Error sending data to {self.peer_id}: {e}")
            self.close()

    def close(self):
        self.running = False
        try:
            self.writer.close()
        except Exception:
            pass

    async def read_loop(self):
        try:
            while self.running:
                line = await self.reader.readline()
                if not line:
                    logger.debug(f"Connection closed by remote {self.peer_id}")
                    break
                
                if len(line) > MAX_MESSAGE_SIZE:
                    logger.warning(f"Message from {self.peer_id} exceeds {MAX_MESSAGE_SIZE} bytes, discarding.")
                    continue
                
                msg = protocol.parse_message(line)
                if not msg:
                    logger.warning(f"Failed to parse JSON message from {self.peer_id or 'unknown peer'}")
                    continue
                
                is_valid, err_msg = protocol.validate_message(msg)
                if not is_valid:
                    logger.warning(f"Invalid message from {self.peer_id or 'unknown peer'}: {err_msg}. Discarding.")
                    continue
                
                await self.router.handle_message(self, msg)
        except asyncio.CancelledError:
            pass
        except Exception as e:
            logger.error(f"Error reading from {self.peer_id}: {e}")
        finally:
            self.close()
            await self.router.handle_disconnect(self)
