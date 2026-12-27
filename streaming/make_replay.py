"""Prépare une journée historique à rejouer en « temps réel » (démo sans clé aisstream.io).

Les horodatages sont décalés pour que la journée se termine maintenant : les fenêtres calculées par la couche
speed tombent dans les dernières 24 h et s'affichent dans Grafana. Le fichier (une ligne JSON par message) est
déposé dans landing/rejeu/, où NiFi le lit et le publie dans Kafka. Le décalage appliqué est noté dans le lac : la
réconciliation (`ais.reconcile`) s'en sert pour retrouver les heures d'origine et comparer avec le batch.
"""
import argparse
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.parquet as pq

from ais.common import REPLAY_INFO

SLIDE_S = 300  # pas des fenêtres : un décalage multiple de 5 min garde les mêmes fenêtres qu'en batch
COLS = ["MMSI", "TSTAMP", "LATITUDE", "LONGITUDE", "SOG", "COG", "HEADING", "NAVSTAT", "TYPE", "NAME"]


def run(src: str, day: str, out: str) -> int:
    d0 = datetime.fromisoformat(day)
    t = pq.read_table(src, columns=COLS)
    ts = pc.cast(t["TSTAMP"], "timestamp[us]")
    t = t.set_column(1, "TSTAMP", ts).filter(pc.and_(pc.greater_equal(ts, d0), pc.less(ts, d0 + timedelta(days=1))))
    rows = t.sort_by("TSTAMP").to_pylist()
    if not rows:
        raise SystemExit(f"Aucun message le {day} dans {src}")
    first, last = rows[0]["TSTAMP"], rows[-1]["TSTAMP"]
    gap_s = (datetime.now(timezone.utc).replace(tzinfo=None) - last).total_seconds()
    shift = timedelta(seconds=gap_s // SLIDE_S * SLIDE_S)
    out_dir = Path(out)
    out_dir.mkdir(parents=True, exist_ok=True)
    for old in out_dir.glob("*.ndjson"):
        old.unlink()
    tmp = out_dir / "rejeu.tmp"
    with open(tmp, "w", encoding="utf-8", newline="\n") as f:
        for r in rows:
            r["TSTAMP"] = (r["TSTAMP"] + shift).strftime("%Y-%m-%dT%H:%M:%S")
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    REPLAY_INFO.parent.mkdir(parents=True, exist_ok=True)
    REPLAY_INFO.write_text(json.dumps({"day": day, "shift_s": int(shift.total_seconds()),
                                       "first_ts": first.isoformat(), "last_ts": last.isoformat()}))
    tmp.rename(out_dir / f"rejeu_{datetime.now():%H%M%S}.ndjson")  # NiFi ne voit le fichier qu'une fois complet
    print(f"[rejeu] {len(rows):,} messages du {day} prêts pour NiFi")
    return len(rows)


if __name__ == "__main__":
    a = argparse.ArgumentParser()
    a.add_argument("--src", default="/data/landing/ais_maroc_2026-05_2026-10.parquet")
    a.add_argument("--day", default="2026-10-15")
    a.add_argument("--out", default="/data/landing/rejeu")
    o = a.parse_args()
    run(o.src, o.day, o.out)
