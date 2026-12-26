"""Crée (ou met à jour) dans Superset la connexion PostgreSQL, les jeux de données et le tableau de bord métier.

À lancer une fois la couche Gold publiée : docker compose exec superset python /app/ais/create_dashboard.py
Rejouable : les objets existants sont mis à jour, pas dupliqués.
"""
import json
import os

from superset.app import create_app

app = create_app()
TITLE = "AIS - Congestion portuaire et anomalies"


def metric(sql, label):
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label, "optionName": f"metric_{abs(hash(label))}"}


def where(sql):
    return [{"expressionType": "SQL", "clause": "WHERE", "sqlExpression": sql}]


DETAIL = "site <> 'TOUS' AND ship_category <> 'TOUS' AND month <> 'TOUS'"
PAR_MOIS = "site <> 'TOUS' AND ship_category = 'TOUS' AND month <> 'TOUS'"
# (nom, table, type de graphique, paramètres, largeur sur 12, hauteur) par onglet
TABS = {
    "Congestion": [
        ("Attente médiane Casablanca (h)", "wait_cube", "big_number_total",
         {"metric": metric("MAX(median_wait_h)", "heures"),
          "adhoc_filters": where("site='CASABLANCA' AND ship_category='TOUS' AND month='TOUS'")}, 4, 25),
        ("Attente médiane Tanger Med (h)", "wait_cube", "big_number_total",
         {"metric": metric("MAX(median_wait_h)", "heures"),
          "adhoc_filters": where("site='TANGER_MED' AND ship_category='TOUS' AND month='TOUS'")}, 4, 25),
        ("Entrées au port après attente", "wait_cube", "big_number_total",
         {"metric": metric("MAX(n_episodes)", "entrées"),
          "adhoc_filters": where("site='TOUS' AND ship_category='TOUS' AND month='TOUS'")}, 4, 25),
        ("Navires au mouillage par jour", "port_daily_kpi", "echarts_timeseries_line",
         {"x_axis": "event_date", "time_grain_sqla": "P1D", "metrics": [metric("SUM(n_at_anchor)", "navires")],
          "groupby": ["site"], "row_limit": 10000, "show_legend": True}, 12, 50),
        ("Attente médiane par mois (h)", "wait_cube", "echarts_timeseries_bar",
         {"x_axis": "month", "metrics": [metric("MAX(median_wait_h)", "médiane")], "groupby": ["site"],
          "adhoc_filters": where(PAR_MOIS), "row_limit": 1000, "show_legend": True, "show_value": True}, 6, 50),
        ("Attente du 90e centile par mois (h)", "wait_cube", "echarts_timeseries_bar",
         {"x_axis": "month", "metrics": [metric("MAX(p90_wait_h)", "p90")], "groupby": ["site"],
          "adhoc_filters": where(PAR_MOIS), "row_limit": 1000, "show_legend": True, "show_value": True}, 6, 50),
    ],
    "Escales et cube": [
        ("Cube : attente médiane (h) par site, catégorie et mois", "wait_cube", "pivot_table_v2",
         {"groupbyRows": ["site", "ship_category"], "groupbyColumns": ["month"],
          "metrics": [metric("MAX(median_wait_h)", "médiane (h)")], "adhoc_filters": where(DETAIL),
          "aggregateFunction": "Maximum", "valueFormat": ".1f", "row_limit": 10000}, 12, 50),
        ("Distribution des temps d'attente (h)", "anchorage_episodes", "histogram_v2",
         {"column": "wait_hours", "groupby": ["site"], "bins": 30, "adhoc_filters": where("entered_port"),
          "row_limit": 10000, "show_legend": True}, 12, 50),
    ],
    "Anomalies": [
        ("Alertes par jour et par catégorie", "vessel_anomalies", "echarts_timeseries_bar",
         {"x_axis": "event_date", "time_grain_sqla": "P1D", "metrics": [metric("COUNT(*)", "alertes")],
          "groupby": ["ship_category"], "stack": "Stack", "row_limit": 10000, "show_legend": True}, 12, 45),
        ("Liste des alertes (navires pseudonymisés)", "vessel_anomalies", "table",
         {"query_mode": "raw", "all_columns": ["event_date", "ship_category", "anomaly_score", "top_feature",
                                               "rule_ais_gap", "rule_position_jump", "rule_stopped_offzone",
                                               "rule_speed_gt30"],
          "order_by_cols": ["[\"anomaly_score\", false]"], "row_limit": 1000, "page_length": 25,
          "include_search": True}, 12, 60),
    ],
    "Trafic": [
        ("Navires par jour et par catégorie", "traffic_daily", "echarts_area",
         {"x_axis": "event_date", "time_grain_sqla": "P1D", "metrics": [metric("SUM(n_vessels)", "navires")],
          "groupby": ["ship_category"], "adhoc_filters": where("zone = 'HORS_ZONE'"), "row_limit": 10000,
          "show_legend": True}, 12, 50),
        ("Navires dans les zones portuaires, par zone", "traffic_daily", "echarts_timeseries_line",
         {"x_axis": "event_date", "time_grain_sqla": "P1D", "metrics": [metric("SUM(n_vessels)", "navires")],
          "groupby": ["zone"], "adhoc_filters": where("zone <> 'HORS_ZONE'"), "row_limit": 10000,
          "show_legend": True}, 12, 50),
    ],
}


def layout(tabs):
    """Structure de la page (position_json) : un onglet par thème, les graphiques rangés par lignes de 12 colonnes."""
    pos = {"DASHBOARD_VERSION_KEY": "v2",
           "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["TABS-ais"]},
           "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": TITLE}},
           "TABS-ais": {"id": "TABS-ais", "type": "TABS", "children": [], "parents": ["ROOT_ID"], "meta": {}}}
    for t, (name, charts) in enumerate(tabs.items()):
        tab = f"TAB-{t}"
        pos["TABS-ais"]["children"].append(tab)
        pos[tab] = {"id": tab, "type": "TAB", "children": [], "parents": ["ROOT_ID", "TABS-ais"], "meta": {"text": name}}
        used, row = 12, None
        for c, (chart, width, height) in enumerate(charts):
            if used + width > 12:
                row, used = f"ROW-{t}-{c}", 0
                pos[tab]["children"].append(row)
                pos[row] = {"id": row, "type": "ROW", "children": [], "parents": ["ROOT_ID", "TABS-ais", tab],
                            "meta": {"background": "BACKGROUND_TRANSPARENT"}}
            used += width
            cid = f"CHART-{chart.id}"
            pos[row]["children"].append(cid)
            pos[cid] = {"id": cid, "type": "CHART", "children": [], "parents": ["ROOT_ID", "TABS-ais", tab, row],
                        "meta": {"chartId": chart.id, "width": width, "height": height, "sliceName": chart.slice_name}}
    return pos


with app.app_context():
    from flask import g
    from superset import db, security_manager
    from superset.connectors.sqla.models import SqlaTable
    from superset.models.core import Database
    from superset.models.dashboard import Dashboard
    from superset.models.slice import Slice

    admin = g.user = security_manager.find_user("admin")

    base = db.session.query(Database).filter_by(database_name="ais_gold").first() or Database(database_name="ais_gold")
    base.set_sqlalchemy_uri(f"postgresql+psycopg2://bi_reader:{os.environ['BI_READER_PASSWORD']}@postgres:5432/ais")
    base.expose_in_sqllab = True
    db.session.add(base)
    db.session.commit()

    tables = {}
    for name in sorted({c[1] for charts in TABS.values() for c in charts}):
        t = db.session.query(SqlaTable).filter_by(table_name=name, database_id=base.id).first() \
            or SqlaTable(table_name=name, schema="ais_gold", database=base, owners=[admin])
        db.session.add(t)
        db.session.flush()
        t.fetch_metadata()  # lit les colonnes dans PostgreSQL
        tables[name] = t
    db.session.commit()

    placed, slices = {}, []
    for tab, charts in TABS.items():
        placed[tab] = []
        for name, table, viz, params, width, height in charts:
            t = tables[table]
            s = db.session.query(Slice).filter_by(slice_name=name).first() or Slice(slice_name=name, owners=[admin])
            s.viz_type, s.datasource_type, s.datasource_id, s.datasource_name = viz, "table", t.id, t.name
            s.params = json.dumps({"viz_type": viz, "datasource": f"{t.id}__table", "adhoc_filters": [],
                                   "time_range": "No filter", **params})
            s.query_context = None
            db.session.add(s)
            db.session.flush()
            placed[tab].append((s, width, height))
            slices.append(s)

    d = db.session.query(Dashboard).filter_by(slug="ais").first() or Dashboard(slug="ais", owners=[admin])
    d.dashboard_title, d.published, d.slices = TITLE, True, slices
    d.position_json = json.dumps(layout(placed))
    d.json_metadata = json.dumps({"color_scheme": "supersetColors", "refresh_frequency": 0})
    db.session.add(d)
    db.session.commit()
    print(f"[superset] tableau de bord « {TITLE} » prêt : {len(slices)} graphiques, adresse /superset/dashboard/ais/")
