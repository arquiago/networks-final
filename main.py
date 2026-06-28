import asyncio
import logging
import sys
from config import load_config
from p2p_client import P2PClient

def setup_logging(level_name: str, log_file: str = None):
    numeric_level = getattr(logging, level_name.upper(), logging.INFO)
    
    # We use a custom formatter to make logs distinct from chat messages
    formatter = logging.Formatter('[%(asctime)s] [%(name)s] %(levelname)s: %(message)s', datefmt='%H:%M:%S')
    
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(formatter)
    handler.setLevel(numeric_level)
    
    root_logger = logging.getLogger()
    root_logger.setLevel(logging.DEBUG)  # Root captures everything; handlers filter
    
    # Remove any existing handlers
    if root_logger.hasHandlers():
        root_logger.handlers.clear()
        
    root_logger.addHandler(handler)
    
    # Optional file logging for detailed output
    if log_file:
        file_formatter = logging.Formatter('[%(asctime)s] [%(name)s] %(levelname)s: %(message)s')
        file_handler = logging.FileHandler(log_file, encoding='utf-8')
        file_handler.setFormatter(file_formatter)
        file_handler.setLevel(logging.DEBUG)
        root_logger.addHandler(file_handler)
    
    # Optionally lower noise from asyncio
    logging.getLogger("asyncio").setLevel(logging.WARNING)

async def main():
    config = load_config()
    setup_logging(config.log_level, getattr(config, 'log_file', None))
    
    logger = logging.getLogger("Main")
    logger.info(f"Starting PyP2p client {config.peer_id}...")
    
    client = P2PClient(config)
    
    try:
        await client.start()
    except KeyboardInterrupt:
        logger.info("Keyboard interrupt received.")
        await client.shutdown()
    except Exception as e:
        logger.error(f"Fatal error: {e}")
        await client.shutdown()
        
if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
