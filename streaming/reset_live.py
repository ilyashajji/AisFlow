"""Remet à zéro l'affichage temps réel avant un nouveau rejeu (à lancer couche speed arrêtée).

Sans cela, le watermark du rejeu précédent ferait ignorer les messages du suivant, jugés trop en retard.
La table brute bronze/ais_stream et son checkpoint sont conservés.
"""
import os
import shutil
from pathlib import Path

import psycopg2

from ais.common import GOLD, LAKE, REPLAY_INFO
from ais.reconcile import PG_DDL

for p in (LAKE / "_checkpoints" / "live_postgres", LAKE / "_checkpoints" / "live_port_status", GOLD / "live_port_status"):
    shutil.rmtree(p, ignore_errors=True)
for old in Path("/data/landing/rejeu").glob("*.ndjson"):  # sinon NiFi, recréé, relirait l'ancien rejeu
    old.unlink()
REPLAY_INFO.unlink(missing_ok=True)
con = psycopg2.connect(os.environ["AIS_PG_URL"].removeprefix("jdbc:"), user="ais", password=os.environ["AIS_PG_PASSWORD"])
with con, con.cursor() as cur:
    cur.execute("TRUNCATE ais_gold.live_port_status")
    cur.execute(PG_DDL)
    cur.execute("TRUNCATE ais_gold.port_status_reconciled")
print("[rejeu] affichage temps réel remis à zéro")
