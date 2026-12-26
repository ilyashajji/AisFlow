"""Contrôles qualité Great Expectations sur la couche Silver (porte de qualité du pipeline).

Les attentes « bloquantes » arrêtent le DAG Airflow si elles échouent ;
les attentes « surveillées » sont seulement rapportées (taux mesuré vs seuil).
Rapport JSON écrit dans reports/quality_silver.json.
"""
import json
import sys

import great_expectations as gx
import great_expectations.expectations as E

from ais.common import REPORTS, SILVER, spark

SUITE = [
    # (expectation, bloquante ?)
    (E.ExpectTableRowCountToBeBetween(min_value=1_000_000), True),
    (E.ExpectColumnValuesToNotBeNull(column="mmsi_hash"), True),
    (E.ExpectColumnValuesToNotBeNull(column="ts"), True),
    (E.ExpectColumnValueLengthsToEqual(column="mmsi_hash", value=64), True),
    (E.ExpectColumnValuesToBeBetween(column="lat", min_value=33.0, max_value=36.5), True),
    (E.ExpectColumnValuesToBeBetween(column="lon", min_value=-10.0, max_value=-5.0), True),
    (E.ExpectCompoundColumnsToBeUnique(column_list=["mmsi_hash", "ts"]), True),
    (E.ExpectColumnValuesToNotBeInSet(column="ship_type", value_set=[36, 37]), True),
    (E.ExpectColumnValuesToBeBetween(column="sog", min_value=0, max_value=50, mostly=0.999), False),
    (E.ExpectColumnValuesToBeBetween(column="cog", min_value=0, max_value=360), False),
    (E.ExpectColumnValuesToBeInSet(column="navstat", value_set=list(range(15))), False),
    (E.ExpectColumnValuesToNotBeNull(column="sog", mostly=0.99), False),
    (E.ExpectColumnValuesToNotBeNull(column="ship_type", mostly=0.90), False),
    (E.ExpectColumnValuesToBeInSet(column="is_jump", value_set=[False], mostly=0.99), False),
    (E.ExpectColumnValuesToBeInSet(column="zone", value_set=["TM_PORT", "TM_ANCH", "CASA_PORT", "CASA_ANCH"]), False),
]


def run() -> bool:
    s = spark("ais-quality")
    df = s.read.format("delta").load(SILVER)
    ctx = gx.get_context(mode="ephemeral")
    batch = (ctx.data_sources.add_spark(name="lake")
             .add_dataframe_asset(name="silver_ais_positions")
             .add_batch_definition_whole_dataframe("all")
             .get_batch(batch_parameters={"dataframe": df}))
    out, ok = [], True
    for exp, blocking in SUITE:
        r = batch.validate(exp).to_json_dict()
        res = r.get("result", {})
        row = {"expectation": exp.expectation_type, "kwargs": {k: getattr(exp, k) for k in
               ("column", "column_list", "min_value", "max_value", "mostly", "value") if getattr(exp, k, None) is not None},
               "blocking": blocking, "success": r["success"],
               "unexpected_percent": res.get("unexpected_percent"), "observed": res.get("observed_value")}
        out.append(row)
        ok &= r["success"] or not blocking
        print(("OK  " if r["success"] else ("FAIL" if blocking else "WARN")), exp.expectation_type,
              row["kwargs"].get("column", row["kwargs"].get("column_list", "")),
              f"unexpected={res.get('unexpected_percent')}" if res.get("unexpected_percent") is not None else res.get("observed_value", ""))
    REPORTS.mkdir(parents=True, exist_ok=True)
    (REPORTS / "quality_silver.json").write_text(json.dumps({"gate_passed": ok, "checks": out}, indent=1, default=str))
    print("[quality] porte de qualité :", "PASSÉE" if ok else "ÉCHEC")
    return ok


if __name__ == "__main__":
    sys.exit(0 if run() else 1)
