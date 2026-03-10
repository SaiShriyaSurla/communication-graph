import asyncio
import json
import os
from datetime import datetime, timezone

from aiokafka import AIOKafkaConsumer
from neo4j import GraphDatabase


KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "comm-events")

NEO4J_URI = os.getenv("NEO4J_URI", "bolt://localhost:7687")
NEO4J_USER = os.getenv("NEO4J_USER", "neo4j")
NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD", "password")


def ensure_constraints(driver):
    cypher = """
    CREATE CONSTRAINT entity_id IF NOT EXISTS
    FOR (e:Entity) REQUIRE e.id IS UNIQUE
    """
    with driver.session() as session:
        session.run(cypher)


def upsert_event(driver, ts, src, dst, channel, weight):
    cypher = """
    MERGE (a:Entity {id: $src})
    MERGE (b:Entity {id: $dst})
    MERGE (a)-[r:COMMUNICATES {channel: $channel}]->(b)
    ON CREATE SET r.count = $weight, r.first_ts = $ts, r.last_ts = $ts
    ON MATCH SET r.count = r.count + $weight, r.last_ts = $ts
    """
    with driver.session() as session:
        session.run(
            cypher,
            src=src,
            dst=dst,
            channel=channel,
            weight=weight,
            ts=ts,
        )


async def main():
    driver = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD))
    ensure_constraints(driver)

    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    await consumer.start()
    try:
        async for msg in consumer:
            event = msg.value
            ts = event.get("ts") or datetime.now(timezone.utc).isoformat()
            src = event["src"]
            dst = event["dst"]
            channel = event.get("channel", "unknown")
            weight = int(event.get("weight", 1))

            upsert_event(driver, ts, src, dst, channel, weight)
            print(f"wrote edge {src} -> {dst} ({channel}) +{weight} at {ts}")
    finally:
        await consumer.stop()
        driver.close()


if __name__ == "__main__":
    asyncio.run(main())
