import asyncio
import logging
from typing import Callable, Coroutine

logger = logging.getLogger("CLI")

class CLI:
    def __init__(self, p2p_client):
        self.client = p2p_client
        self.running = True

    async def run(self):
        loop = asyncio.get_event_loop()
        while self.running:
            try:
                # Use run_in_executor to not block the asyncio loop
                line = await loop.run_in_executor(None, lambda: input("> "))
                line = line.strip()
                if not line:
                    continue
                await self.handle_command(line)
            except EOFError:
                break
            except asyncio.CancelledError:
                break
            except Exception as e:
                print(f"CLI Error: {e}")

    async def handle_command(self, line: str):
        parts = line.split(" ", 1)
        cmd = parts[0]
        args = parts[1] if len(parts) > 1 else ""

        if cmd == "/peers":
            # Trigger a fresh DISCOVER from the Rendezvous server
            namespace_filter = args.strip() if args.strip() else None
            
            if namespace_filter and namespace_filter.startswith("#"):
                # Namespace-specific discover
                ns = namespace_filter[1:]
                print(f"Discovering peers in namespace '{ns}'...")
                peers_data = await self.client.rdv.discover(namespace=ns)
            elif namespace_filter == "*" or namespace_filter is None:
                # Global discover
                print("Discovering all peers...")
                peers_data = await self.client.rdv.discover()
            else:
                print("Usage: /peers [* | #namespace]")
                return
            
            if peers_data:
                print("--- Discovered Peers ---")
                for pdata in peers_data:
                    pid = f"{pdata['name']}@{pdata['namespace']}"
                    local_peer = self.client.peer_table.get_peer(pid)
                    state = local_peer.state.name if local_peer else "UNKNOWN"
                    print(f"{pid} - IP:{pdata['ip']}:{pdata['port']} - State:{state} - TTL:{pdata.get('ttl', '?')}s")
                print("------------------------")
            else:
                print("No peers found.")
        elif cmd == "/msg":
            if " " not in args:
                print("Usage: /msg <peer_id> <mensagem>")
                return
            dst, msg = args.split(" ", 1)
            await self.client.router.send_unicast(dst, msg)
        elif cmd == "/pub":
            if " " not in args:
                print("Usage: /pub [* | #namespace] <mensagem>")
                return
            dst, msg = args.split(" ", 1)
            if dst.startswith("#"):
                await self.client.router.send_broadcast(dst[1:], msg)
            elif dst == "*":
                await self.client.router.send_broadcast(None, msg)
            else:
                print("Invalid target for /pub. Use * or #namespace.")
        elif cmd == "/conn":
            conns = self.client.router.active_conns
            print("--- Active Connections ---")
            for pid, conn in conns.items():
                direction = "Outbound" if conn.is_outbound else "Inbound"
                print(f"{pid} ({direction})")
            print("--------------------------")
        elif cmd == "/rtt":
            peers = self.client.peer_table.get_connected_peers()
            print("--- RTT Info ---")
            for p in peers:
                rtt = f"{p.last_rtt_ms:.2f} ms" if p.last_rtt_ms else "N/A"
                print(f"{p.peer_id}: {rtt}")
            print("----------------")
        elif cmd == "/reconnect":
            print("Forcing peer discovery and reconnection...")
            await self.client.discover_and_connect()
        elif cmd == "/log":
            level = args.upper()
            levels = ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
            if level in levels:
                root = logging.getLogger()
                root.setLevel(level)
                # Also update handler levels so the filter actually takes effect
                for handler in root.handlers:
                    handler.setLevel(level)
                print(f"Log level set to {level}")
            else:
                print(f"Invalid log level. Use one of {levels}")
        elif cmd == "/quit":
            print("Exiting...")
            self.running = False
            await self.client.shutdown()
        else:
            print(f"Unknown command: {cmd}")
