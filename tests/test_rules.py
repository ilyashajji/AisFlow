"""Tests unitaires des règles métier (pytest -q)."""
import pytest
from pyspark.sql import Row
from pyspark.sql import functions as F

from ais.common import SALT, haversine_nm, spark, zone_col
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
