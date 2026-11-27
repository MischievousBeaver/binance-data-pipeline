"""Binance websocket -> Kafka. Runs until stopped (Ctrl+C or docker stop).

From WSL:        python -m src.stream_pipeline.run_producer
In docker:       the `producer` service in docker/compose-kafka.yml
"""
import asyncio
import signal

from src.stream_pipeline.stream_components import BinanceStreamProducer


async def main():
    producer = BinanceStreamProducer()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, producer.stop)    # finish the current message, flush, exit
    await producer.run()


if __name__ == "__main__":
    asyncio.run(main())
