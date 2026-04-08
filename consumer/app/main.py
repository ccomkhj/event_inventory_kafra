import logging

from app.consumer import InventoryConsumer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(name)s %(levelname)s %(message)s",
)


def main():
    consumer = InventoryConsumer()
    consumer.run()


if __name__ == "__main__":
    main()
