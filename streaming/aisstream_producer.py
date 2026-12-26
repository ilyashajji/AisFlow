"""Couche speed - producteur : flux WebSocket aisstream.io -> topic Kafka `ais.raw`.

En production ce rôle est tenu par NiFi (ConnectWebSocket -> PublishKafkaRecord, voir
docker/nifi/README.md) ; ce script est l'équivalent léger pour le développement et la démo.
Variables : AISSTREAM_API_KEY (clé gratuite sur aisstream.io), KAFKA_BOOTSTRAP (défaut localhost:9092).
Mode --replay FICHIER.parquet : rejoue des positions historiques (démo sans clé ni internet).
"""
import argparse
import asyncio
import json
import os
import time

from kafka import KafkaProducer  # kafka-python-ng

TOPIC = "ais.raw"
BBOX = [[[33.0, -10.0], [36.5, -5.0]]]  # Maroc atlantique + détroit de Gibraltar


def producer():
    return KafkaProducer(bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"),
                         value_serializer=lambda v: json.dumps(v).encode(), key_serializer=lambda k: str(k).encode(),
                         linger_ms=50, acks=1)


def to_record(msg: dict):
    """Normalise un message aisstream au schéma bronze (mêmes noms que le dataset historique)."""
    meta, body = msg.get("MetaData", {}), msg.get("Message", {})
    pr = body.get("PositionReport") or body.get("StandardClassBPositionReport")
    if not pr:
        return None
    return {"MMSI": meta.get("MMSI"), "TSTAMP": meta.get("time_utc"), "LATITUDE": pr.get("Latitude"),
            "LONGITUDE": pr.get("Longitude"), "SOG": pr.get("Sog"), "COG": pr.get("Cog"),
            "HEADING": pr.get("TrueHeading"), "NAVSTAT": pr.get("NavigationalStatus"),
            "NAME": (meta.get("ShipName") or "").strip(), "TYPE": None}


async def live():
    import websockets
    key = os.environ["AISSTREAM_API_KEY"]
    p = producer()
    async with websockets.connect("wss://stream.aisstream.io/v0/stream") as ws:
        await ws.send(json.dumps({"APIKey": key, "BoundingBoxes": BBOX,
                                  "FilterMessageTypes": ["PositionReport", "StandardClassBPositionReport"]}))
        n = 0
        async for raw in ws:
            rec = to_record(json.loads(raw))
            if rec:
                p.send(TOPIC, key=rec["MMSI"], value=rec)
                n += 1
                if n % 500 == 0:
                    print(f"{n} messages publiés")


def replay(path: str, speed: float):
    """Rejoue un Parquet historique dans l'ordre chronologique, accéléré `speed` fois."""
    import pyarrow.parquet as pq
    t = pq.read_table(path).sort_by("TSTAMP").to_pylist()
    p, prev = producer(), None
    for i, r in enumerate(t):
        ts = r["TSTAMP"]
        if prev is not None and speed > 0:
            time.sleep(max(0.0, (ts - prev).total_seconds() / speed))
        prev = ts
        r = {k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in r.items()}
        p.send(TOPIC, key=r["MMSI"], value=r)
        if i % 5000 == 0:
            print(f"{i} / {len(t)} messages rejoués ({ts})")
    p.flush()


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--replay", help="Parquet historique à rejouer au lieu du flux live")
    a.add_argument("--speed", type=float, default=600, help="facteur d'accélération du replay (600 = 10 min/s)")
    o = a.parse_args()
    replay(o.replay, o.speed) if o.replay else asyncio.run(live())
