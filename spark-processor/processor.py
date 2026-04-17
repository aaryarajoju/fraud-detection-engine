import json
import time
from datetime import datetime, timezone

import redis as redis_lib
import requests
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, udf
from pyspark.sql.types import (
    DoubleType,
    FloatType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)


KAFKA_BROKER = "kafka:29092"
TOPIC = "transactions"
REDIS_HOST = "redis"
REDIS_PORT = 6379
FRAUD_MODEL_URL = "http://fraud-model:5001/predict"
FRAUD_THRESHOLD = 0.30

VELOCITY_1MIN = 60       
VELOCITY_10MIN = 600     
AVG_ALPHA = 0.1          

API_RETRIES = 3
API_BACKOFF = 0.05       

SPARK_MASTER = "local[2]"



TXN_SCHEMA = StructType([
    StructField("transaction_id",    StringType(),  True),
    StructField("card_id",           StringType(),  True),
    StructField("amount",            DoubleType(),  True),
    StructField("merchant_id",       StringType(),  True),
    StructField("merchant_risk_score", FloatType(), True),
    StructField("is_international",  IntegerType(), True),
    StructField("timestamp",         StringType(),  True),
    StructField("hour_of_day",       IntegerType(), True),
])



_redis_client = None


def _redis() -> redis_lib.Redis:
    global _redis_client
    if _redis_client is None:
        _redis_client = redis_lib.Redis(
            host=REDIS_HOST, port=REDIS_PORT, decode_responses=True
        )
    return _redis_client



def _enrich_features_fn(card_id: str, amount: float, timestamp: str) -> str:
    try:
        r = _redis()
        now_s = datetime.fromisoformat(timestamp).timestamp()
        member = str(now_s)  

        vel_key = f"vel:{card_id}"
        pipe = r.pipeline()

        
        pipe.zadd(vel_key, {member: now_s})
        
        pipe.zremrangebyscore(vel_key, "-inf", now_s - VELOCITY_10MIN)
        pipe.execute()

        
        v1 = r.zcount(vel_key, now_s - VELOCITY_1MIN, now_s)
        v10 = r.zcount(vel_key, now_s - VELOCITY_10MIN, now_s)

        
        avg_key = f"avg:{card_id}"
        raw_ema = r.hget(avg_key, "ema")
        ema = float(raw_ema) if raw_ema else amount
        new_ema = ALPHA * amount + (1 - ALPHA) * ema
        r.hset(avg_key, "ema", new_ema)

        ratio = round(amount / new_ema, 4) if new_ema else 1.0

        return json.dumps({
            "txn_velocity_1min": int(v1),
            "txn_velocity_10min": int(v10),
            "amount_vs_avg_ratio": float(ratio),
        })
    except Exception as exc:  
        
        return json.dumps({
            "txn_velocity_1min": 0,
            "txn_velocity_10min": 0,
            "amount_vs_avg_ratio": 1.0,
            "_error": str(exc),
        })



ALPHA = AVG_ALPHA

enrich_features_udf = udf(_enrich_features_fn, StringType())


def _score_fn(
    transaction_id: str,
    amount: float,
    hour_of_day: int,
    merchant_risk_score: float,
    is_international: int,
    velocity_json: str,
) -> float:
    try:
        vel = json.loads(velocity_json) if velocity_json else {}
        payload = {
            "transaction_id": transaction_id,
            "amount": float(amount),
            "hour_of_day": int(hour_of_day),
            "txn_velocity_1min": vel.get("txn_velocity_1min", 0),
            "txn_velocity_10min": vel.get("txn_velocity_10min", 0),
            "merchant_risk_score": float(merchant_risk_score),
            "amount_vs_avg_ratio": float(vel.get("amount_vs_avg_ratio", 1.0)),
            "is_international": int(is_international),
        }

        last_exc = None
        for attempt in range(1, API_RETRIES + 1):
            try:
                resp = requests.post(FRAUD_MODEL_URL, json=payload, timeout=2)
                resp.raise_for_status()
                return float(resp.json()["fraud_probability"])
            except Exception as exc:  
                last_exc = exc
                if attempt < API_RETRIES:
                    time.sleep(API_BACKOFF * attempt)

        print(f"[SPARK] fraud-model unreachable after {API_RETRIES} retries: {last_exc}")
        return 0.0

    except Exception as exc:  
        print(f"[SPARK] score_fn error: {exc}")
        return 0.0


score_udf = udf(_score_fn, FloatType())


def _flag_transaction(row) -> None:
    """Write a flagged transaction to the Redis sorted set."""
    r = _redis()
    payload = json.dumps({
        "transaction_id": row.transaction_id,
        "card_id": row.card_id,
        "amount": row.amount,
        "merchant_id": row.merchant_id,
        "merchant_risk_score": row.merchant_risk_score,
        "is_international": row.is_international,
        "timestamp": row.timestamp,
        "fraud_probability": row.fraud_probability,
    })
    r.zadd("flagged_transactions", {payload: float(row.fraud_probability)})


def process_batch(batch_df, batch_id: int) -> None:
    rows = batch_df.collect()
    if not rows:
        return

    r = _redis()  
    pipe = r.pipeline()

    for row in rows:
        prob = row.fraud_probability
        flagged = prob > FRAUD_THRESHOLD
        tag = "[FLAGGED]" if flagged else "[OK]"

        print(
            f"[SPARK] txn_id={row.transaction_id} card={row.card_id} "
            f"amount={row.amount:.2f} fraud_prob={prob:.4f} {tag}"
        )

        if flagged:
            payload = json.dumps({
                "transaction_id": row.transaction_id,
                "card_id": row.card_id,
                "amount": row.amount,
                "merchant_id": row.merchant_id,
                "merchant_risk_score": float(row.merchant_risk_score),
                "is_international": row.is_international,
                "timestamp": row.timestamp,
                "fraud_probability": float(prob),
            })
            pipe.zadd("flagged_transactions", {payload: float(prob)})

    pipe.incrby("total_processed", len(rows))
    pipe.execute()
    print(
        f"[SPARK] batch={batch_id} processed={len(rows)} "
        f"flagged={sum(1 for r in rows if r.fraud_probability > FRAUD_THRESHOLD)} "
        f"ts={datetime.now(timezone.utc).isoformat()}"
    )


def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .master(SPARK_MASTER)
        .appName("FraudDetectionProcessor")
        
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.kafka.consumer.cache.enabled", "false")
        .getOrCreate()
    )


def main() -> None:
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    
    parsed = (
        raw_stream
        .select(
            from_json(col("value").cast("string"), TXN_SCHEMA).alias("txn")
        )
        .select("txn.*")
        .filter(col("transaction_id").isNotNull())
    )

    
    enriched = parsed.withColumn(
        "velocity_json",
        enrich_features_udf(
            col("card_id"),
            col("amount"),
            col("timestamp"),
        ),
    )

    
    scored = enriched.withColumn(
        "fraud_probability",
        score_udf(
            col("transaction_id"),
            col("amount"),
            col("hour_of_day"),
            col("merchant_risk_score"),
            col("is_international"),
            col("velocity_json"),
        ),
    )

    query = (
        scored
        .writeStream
        .trigger(processingTime="200 milliseconds")
        .foreachBatch(process_batch)
        .option("checkpointLocation", "/tmp/fraud_checkpoint")
        .start()
    )

    print("[SPARK] Streaming started. Waiting for transactions …")
    query.awaitTermination()


if __name__ == "__main__":
    main()
