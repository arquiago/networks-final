import asyncio
import json
import logging
from typing import Dict, Any, List, Optional

logger = logging.getLogger("Rendezvous")

class RendezvousClient:
    def __init__(self, rdv_ip: str, rdv_port: int, my_name: str, my_namespace: str, my_listen_port: int):
        self.rdv_ip = rdv_ip
        self.rdv_port = rdv_port
        self.my_name = my_name
        self.my_namespace = my_namespace
        self.my_listen_port = my_listen_port

    async def _send_command(self, payload: dict) -> Optional[dict]:
        """Abre conexão, envia comando, lê resposta e fecha conexão."""
        try:
            reader, writer = await asyncio.open_connection(self.rdv_ip, self.rdv_port)
        except Exception as e:
            logger.error(f"Failed to connect to rendezvous {self.rdv_ip}:{self.rdv_port} - {e}")
            return None

        try:
            data_out = json.dumps(payload) + "\n"
            writer.write(data_out.encode('utf-8'))
            await writer.drain()

            data_in = await reader.readline()
            if not data_in:
                logger.error("Empty response from rendezvous")
                return None
            
            response = json.loads(data_in.decode('utf-8').strip())
            return response
        except Exception as e:
            logger.error(f"Error during rendezvous communication: {e}")
            return None
        finally:
            writer.close()
            await writer.wait_closed()

    async def register(self, ttl: int = 7200) -> bool:
        payload = {
            "type": "REGISTER",
            "namespace": self.my_namespace,
            "name": self.my_name,
            "port": self.my_listen_port,
            "ttl": ttl
        }
        resp = await self._send_command(payload)
        if resp and resp.get("status") == "OK":
            logger.info(f"Registered on rendezvous successfully. TTL={resp.get('ttl')}")
            return True
        else:
            logger.error(f"Failed to register: {resp}")
            return False

    async def discover(self, namespace: Optional[str] = None) -> List[dict]:
        payload = {
            "type": "DISCOVER"
        }
        if namespace:
            payload["namespace"] = namespace
            
        resp = await self._send_command(payload)
        if resp and resp.get("status") == "OK":
            return resp.get("peers", [])
        else:
            logger.error(f"Failed to discover peers: {resp}")
            return []

    async def unregister(self) -> bool:
        payload = {
            "type": "UNREGISTER",
            "namespace": self.my_namespace,
            "name": self.my_name,
            "port": self.my_listen_port
        }
        resp = await self._send_command(payload)
        if resp and resp.get("status") == "OK":
            logger.info("Unregistered from rendezvous.")
            return True
        else:
            logger.error(f"Failed to unregister: {resp}")
            return False
