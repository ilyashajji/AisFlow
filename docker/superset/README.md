# Tableau de bord Superset « AIS - Congestion portuaire et anomalies »

Source : schéma `ais_gold` de PostgreSQL, lu avec le rôle `bi_reader` (lecture seule) et alimenté par `ais.export_serving`.

`create_dashboard.py` crée la connexion, les jeux de données, les 12 graphiques et le tableau de bord, sur quatre onglets :
Congestion, Escales et cube, Anomalies, Trafic. `ais.cmd dashboards` le lance tout seul ; le relancer met à jour les objets
sans les dupliquer, et remplace donc les changements faits à la main sur ces graphiques.

L'image officielle n'a pas le pilote PostgreSQL : le `Dockerfile` de ce dossier l'ajoute.
