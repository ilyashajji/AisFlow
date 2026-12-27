"""Tests unitaires des règles métier (pytest -q)."""
from datetime import datetime, timezone

import pytest
from pyspark.sql import Row
from pyspark.sql import functions as F

from ais.common import SALT, haversine_nm, spark, zone_col
from ais.reconcile import merge, summary
from ais.rules import add_zone, clean_positions, port_status, pseudonymise
from ais.silver_clean import category


@pytest.fixture(scope="session")
def s():
    return spark("tests")


def test_zones(s):
    df = s.createDataFrame([Row(lat=35.88, lon=-5.50), Row(lat=35.90, lon=-5.60), Row(lat=33.61, lon=-7.60),
                            Row(lat=33.68, lon=-7.55), Row(lat=35.89, lon=-5.31)])  # dernier = Ceuta
    assert [r.z for r in df.select(zone_col().alias("z")).collect()] == \
        ["TM_PORT", "TM_ANCH", "CASA_PORT", "CASA_ANCH", None]


def test_haversine_tanger_casa(s):
    d = s.range(1).select(haversine_nm(F.lit(35.88), F.lit(-5.50), F.lit(33.61), F.lit(-7.60)).alias("d")).first().d
    assert 170 < d < 180  # ~ 175 milles nautiques


def test_categories(s):
    df = s.createDataFrame([(70,), (84,), (60,), (30,), (52,), (55,), (None,), (99,)], "t int")
    assert [r.c for r in df.select(category(F.col("t")).alias("c")).collect()] == \
        ["cargo", "tanker", "passenger", "fishing", "tug", "service", "unknown", "other"]


def test_pseudonymisation_stable_et_irreversible(s):
    df = s.createDataFrame([(242123456,), (242123456,), (242999999,)], "m long")
    h = [r.h for r in df.select(F.sha2(F.concat(F.lit(SALT), F.col("m").cast("string")), 256).alias("h")).collect()]
    assert h[0] == h[1] != h[2] and len(h[0]) == 64 and "242123456" not in h[0]


def test_nettoyage_commun_et_fenetres(s):
    """Les deux chemins appellent ces fonctions : règles de rejet, puis comptage par fenêtre de 15 minutes."""
    port = dict(LATITUDE=33.61, LONGITUDE=-7.60, COG=10.0, HEADING=511.0, NAVSTAT=15.0, NAME=" A ")
    raw = s.createDataFrame([
        Row(MMSI=242000001, TSTAMP="2026-10-15 10:07:00", SOG=0.1, TYPE=70.0, **port),
        Row(MMSI=242000002, TSTAMP="2026-10-15 10:08:00", SOG=102.3, TYPE=80.0, **port),  # vitesse inconnue
        Row(MMSI=242000003, TSTAMP="2026-10-15 10:08:00", SOG=0.0, TYPE=37.0, **port),    # plaisance
        Row(MMSI=1234, TSTAMP="2026-10-15 10:08:00", SOG=0.0, TYPE=70.0, **port),         # MMSI invalide
        Row(MMSI=242000004, TSTAMP=None, SOG=0.0, TYPE=70.0, **port)])                    # sans heure
    pos = clean_positions(raw, F.col("TSTAMP").cast("timestamp"))
    assert [(r.mmsi, r.sog, r.heading, r.navstat, r.name) for r in pos.orderBy("mmsi").collect()] == \
        [(242000001, 0.1, None, None, "A"), (242000002, None, None, None, "A")]
    w = port_status(pseudonymise(add_zone(pos)), F.count_distinct).collect()
    assert len(w) == 3 and {(r.site, r.zone, r.n_vessels, r.n_stopped) for r in w} == {("CASABLANCA", "CASA_PORT", 2, 1)}


def test_reconciliation(s):
    """Le batch remplace le temps réel jusqu'à son dernier instant ; ensuite la valeur du temps réel est gardée."""
    cols = "window_start timestamp, window_end timestamp, site string, zone string, n_vessels long, n_stopped long"
    f = lambda h, m, n, k: (datetime(2026, 10, 15, h, m), datetime(2026, 10, 15, h, m + 15), "CASABLANCA", "CASA_PORT", n, k)
    batch = s.createDataFrame([f(10, 0, 20, 10), f(11, 0, 30, 12)], cols)
    live = s.createDataFrame([f(10, 0, 21, 10), f(12, 0, 25, 9)], cols)
    until = int(datetime(2026, 10, 15, 11, 30, tzinfo=timezone.utc).timestamp())
    rec = merge(batch, live, until)
    got = [(r.window_start.hour, r.n_vessels_batch, r.n_vessels_live, r.diff_vessels, r.n_vessels, r.source)
           for r in rec.orderBy("window_start").collect()]
    assert got == [(10, 20, 21, 1, 20, "batch"), (11, 30, 0, -30, 30, "batch"), (12, None, 25, None, 25, "temps réel")]
    r = summary(rec)
    assert r["windows"] == 2 and r["live_only_windows"] == 1
    assert r["vessels"]["relative_gap"] == round(31 / 50, 4) and r["vessels"]["max_gap"] == 30
