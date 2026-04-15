
import time
import random
import logging
import sys
from logging.handlers import RotatingFileHandler

#  realistic honeypot telemetry
RAW_EVENTS = [
    "User login successful",
    "Connection timed out",
    "Port scan detected from IP 45.33.32.156 on ports 22,80,443,8080",
    "Multiple failed login attempts detected for user 'admin' from IP 185.234.219.12",
    "Suspicious SQL query detected: ' OR '1'='1 -- from IP 91.121.88.23",
    "Possible lateral movement detected from host 10.0.0.5 to 10.0.0.8",
    "High volume outbound traffic detected — possible data exfiltration to IP 8.8.8.8",
    "Credential stuffing attack suspected for multiple usernames from IP 103.56.22.91",
    "Unauthorized access attempt to /admin/deleteAll endpoint from IP 172.16.0.3"
]


def setup_logger():
    logger = logging.getLogger("decoy_logger")
    logger.setLevel(logging.INFO)

    formatter = logging.Formatter(
        "[%(asctime)s] [%(levelname)s] [PID:%(process)d] %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%SZ"
    )
    formatter.converter = time.gmtime  # Force UTC

    #STDOUT Handler (for Docker + Agent)
    stream_handler = logging.StreamHandler(sys.stdout)
    stream_handler.setFormatter(formatter)

    #Rotating File Handler (1MB, 3 backups)
    file_handler = RotatingFileHandler(
        "decoy_output.log",
        maxBytes=1 * 1024 * 1024,  # 1MB
        backupCount=3
    )
    file_handler.setFormatter(formatter)

    # Prevent duplicate handlers
    if not logger.handlers:
        logger.addHandler(stream_handler)
        logger.addHandler(file_handler)

    return logger


def main():
    logger = setup_logger()
    logger.info("Starting decoy telemetry emitter...")

    try:
        while True:
            event = random.choice(RAW_EVENTS)

            # Emit event
            logger.info(event)

            time.sleep(random.uniform(0.5, 2.5))

    except KeyboardInterrupt:
        logger.info("Shutting down decoy telemetry emitter...")


if __name__ == "__main__":
    main()