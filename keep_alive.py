import asyncio
import logging
from message_router import MessageRouter

logger = logging.getLogger("KeepAlive")


async def keep_alive_loop(router: MessageRouter, interval: int):
    """Periodically sends PING to all connected peers."""
    logger.info(f"Keep-Alive loop started with interval {interval}s")
    while True:
        try:
            await asyncio.sleep(interval)
            connected = router.peer_table.get_connected_peers()
            
            if connected:
                ping_count = 0
                for p in connected:
                    if p.peer_id in router.active_conns:
                        await router.send_ping(p.peer_id)
                        ping_count += 1
                
                # Log aggregate RTT summary (matching spec format)
                rtts = [p.last_rtt_ms for p in connected if p.last_rtt_ms is not None]
                if rtts:
                    avg_rtt = sum(rtts) / len(rtts)
                    logger.info(f"Sent {ping_count} PINGs | Average RTT = {avg_rtt:.1f} ms")
                else:
                    logger.info(f"Sent {ping_count} PINGs | Average RTT = N/A")
        except asyncio.CancelledError:
            logger.info("Keep-Alive loop cancelled.")
            break
        except Exception as e:
            logger.error(f"Error in keep alive loop: {e}")
