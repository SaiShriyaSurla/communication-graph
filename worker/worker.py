import asyncio
import json
import os
from datetime import datetime, timezone

from aiokafka import AIOKafkaConsumer
from neo4j import GraphDatabase


KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "comm-events")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "comm-anomaly-worker")


NEO4J_URI = os.getenv("NEO4J_URI", "bolt://localhost:7687")
NEO4J_USER = os.getenv("NEO4J_USER", "neo4j")
NEO4J_PASSWORD = os.getenv("NEO4J_PASSWORD", "password")

WINDOW_SECONDS = int(os.getenv("WINDOW_SECONDS", "300"))  # 5 min
BASELINE_WINDOWS = int(os.getenv("BASELINE_WINDOWS", "6"))  # keep small for demo
ALERT_Z_THRESHOLD = float(os.getenv("ALERT_Z_THRESHOLD", "2.5"))


def ensure_constraints(driver):
    statements = [
        "CREATE CONSTRAINT entity_id IF NOT EXISTS FOR (e:Entity) REQUIRE e.id IS UNIQUE",
        "CREATE INDEX commwin_lookup IF NOT EXISTS FOR ()-[r:COMM_WINDOW]-() ON (r.src, r.dst, r.channel, r.window_start)",
        "CREATE INDEX alert_ts IF NOT EXISTS FOR (a:Alert) ON (a.window_start)",
    ]
    with driver.session() as session:
        for s in statements:
            session.run(s)


def window_start_iso(ts: str) -> str:
    dt = datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone(timezone.utc)
    epoch = int(dt.timestamp())
    wstart = (epoch // WINDOW_SECONDS) * WINDOW_SECONDS
    return datetime.fromtimestamp(wstart, tz=timezone.utc).isoformat().replace("+00:00", "Z")


def update_window_and_score(driver, ts, src, dst, channel, weight):
    wstart = window_start_iso(ts)

    cypher = """
    MERGE (a:Entity {id: $src})
    MERGE (b:Entity {id: $dst})
    MERGE (a)-[r:COMM_WINDOW {src: $src, dst: $dst, channel: $channel, window_start: $wstart}]->(b)
    ON CREATE SET r.window_seconds = $wsecs, r.count = 0
    SET r.count = r.count + $weight,
        r.last_ts = $ts

    WITH r
    OPTIONAL MATCH ()-[p:COMM_WINDOW {src: r.src, dst: r.dst, channel: r.channel}]->()
    WHERE p.window_start < r.window_start
    WITH r, p ORDER BY p.window_start DESC
    WITH r, collect(p.count)[0..$baseline] AS prior

    WITH r, prior, size(prior) AS n,
         (CASE WHEN size(prior)=0 THEN 0.0 ELSE reduce(s=0.0, x IN prior | s + toFloat(x)) / size(prior) END) AS mean
    WITH r, prior, n, mean,
         (CASE WHEN n < 2 THEN 0.0 ELSE sqrt(reduce(s=0.0, x IN prior | s + (toFloat(x) - mean)^2) / (n-1)) END) AS std
    WITH r, n, mean, std,
         (CASE
            WHEN std = 0.0 THEN (CASE WHEN r.count > mean THEN 999.0 ELSE 0.0 END)
            ELSE (toFloat(r.count) - mean) / std
          END) AS z

    FOREACH (_ IN CASE WHEN n >= 3 AND z >= $zthresh THEN [1] ELSE [] END |
      MERGE (al:Alert {src: r.src, dst: r.dst, channel: r.channel, window_start: r.window_start})
      SET al.z = z,
          al.current_count = r.count,
          al.baseline_mean = mean,
          al.baseline_std = std,
          al.window_seconds = r.window_seconds,
          al.last_ts = r.last_ts
    )
    RETURN r.count AS current_count, mean AS baseline_mean, std AS baseline_std, z AS z
    """

    with driver.session() as session:
        rec = session.run(
            cypher,
            src=src,
            dst=dst,
            ts=ts,
            channel=channel,
            weight=weight,
            wstart=wstart,
            wsecs=WINDOW_SECONDS,
            baseline=BASELINE_WINDOWS,
            zthresh=ALERT_Z_THRESHOLD,
        ).single()
        return wstart, rec["current_count"], rec["baseline_mean"], rec["baseline_std"], rec["z"]


async def main():
    driver = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD))
    ensure_constraints(driver)

    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=KAFKA_GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    await consumer.start()
    try:
        async for msg in consumer:
            event = msg.value
            ts = event.get("ts") or datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
            src = event["src"]
            dst = event["dst"]
            channel = event.get("channel", "unknown")
            weight = int(event.get("weight", 1))

            wstart, cur, mean, std, z = update_window_and_score(driver, ts, src, dst, channel, weight)
            print(f"{wstart} {src}->{dst} [{channel}] count={cur} mean={mean:.2f} std={std:.2f} z={z:.2f}")
    finally:
        await consumer.stop()
        driver.close()


if __name__ == "__main__":
    asyncio.run(main())
