import json
import random
import time
import uuid
from datetime import datetime, timezone
from typing import Optional

from faker import Faker
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable



KAFKA_BROKER = "kafka:9092"
TOPIC = "transactions"

NORMAL_TPS = 10          
FRAUD_BURST_INTERVAL = 30  
FRAUD_BURST_COUNT = 8    
FRAUD_BURST_WINDOW = 5   

CARD_POOL_SIZE = 200
MERCHANT_POOL_SIZE = 50

CONNECT_RETRIES = 30
CONNECT_RETRY_DELAY = 2  


fake = Faker()
Faker.seed(0)
random.seed(0)

CARD_POOL = [f"card_{fake.bothify('????####').upper()}" for _ in range(CARD_POOL_SIZE)]
MERCHANT_POOL = [f"merch_{fake.bothify('??###').upper()}" for _ in range(MERCHANT_POOL_SIZE)]


MERCHANT_RISK = {m: round(random.uniform(0.0, 1.0), 4) for m in MERCHANT_POOL}  


random.seed()


def connect(broker: str = KAFKA_BROKER) -> KafkaProducer:
    for attempt in range(1, CONNECT_RETRIES + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=broker,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                retries=5,
            )
            print(f"[PRODUCER] Connected to Kafka at {broker} (attempt {attempt})")
            return producer
        except NoBrokersAvailable:
            print(f"[PRODUCER] Broker not available, retrying {attempt}/{CONNECT_RETRIES} in {CONNECT_RETRY_DELAY}s …")
            time.sleep(CONNECT_RETRY_DELAY)
    raise RuntimeError(f"[PRODUCER] Could not connect to Kafka after {CONNECT_RETRIES} attempts.")


def make_transaction(
    card_id: Optional[str] = None,
    amount: Optional[float] = None,
    merchant_id: Optional[str] = None,
    is_international: Optional[int] = None,
) -> dict:
    now = datetime.now(timezone.utc)
    card_id = card_id or random.choice(CARD_POOL)
    merchant_id = merchant_id or random.choice(MERCHANT_POOL)

    if amount is None:
        amount = round(random.uniform(10.0, 500.0), 2)

    if is_international is None:
        is_international = int(random.random() < 0.15)

    return {
        "transaction_id": str(uuid.uuid4()),
        "card_id": card_id,
        "amount": amount,
        "merchant_id": merchant_id,
        "merchant_risk_score": MERCHANT_RISK[merchant_id],
        "is_international": is_international,
        "timestamp": now.isoformat(),
        "hour_of_day": now.hour,
    }


def send(producer: KafkaProducer, txn: dict) -> None:
    producer.send(TOPIC, value=txn)
    print(
        f"[PRODUCER] txn_id={txn['transaction_id']} card={txn['card_id']} "
        f"amount={txn['amount']:.2f} merchant={txn['merchant_id']} "
        f"risk={txn['merchant_risk_score']} intl={txn['is_international']} "
        f"ts={txn['timestamp']}"
    )


def inject_fraud_burst(producer: KafkaProducer) -> None:
    card_id = random.choice(CARD_POOL)
    merchant_id = random.choice(MERCHANT_POOL)
    print(
        f"[PRODUCER] *** FRAUD BURST — card={card_id} merchant={merchant_id} "
        f"({FRAUD_BURST_COUNT} txns over {FRAUD_BURST_WINDOW}s) ***"
    )
    delay = FRAUD_BURST_WINDOW / FRAUD_BURST_COUNT
    for _ in range(FRAUD_BURST_COUNT):
        txn = make_transaction(
            card_id=card_id,
            amount=round(random.uniform(800.0, 4500.0), 2),
            merchant_id=merchant_id,
            is_international=1,
        )
        send(producer, txn)
        time.sleep(delay)


def main() -> None:
    producer = connect()

    normal_interval = 1.0 / NORMAL_TPS
    last_burst_time = time.monotonic()

    print(f"[PRODUCER] Streaming to topic '{TOPIC}' at ~{NORMAL_TPS} TPS. Fraud burst every {FRAUD_BURST_INTERVAL}s.")

    while True:
        loop_start = time.monotonic()

        
        if loop_start - last_burst_time >= FRAUD_BURST_INTERVAL:
            inject_fraud_burst(producer)
            last_burst_time = time.monotonic()

        
        txn = make_transaction()
        send(producer, txn)

        elapsed = time.monotonic() - loop_start
        sleep_for = max(0.0, normal_interval - elapsed)
        time.sleep(sleep_for)


if __name__ == "__main__":
    main()
