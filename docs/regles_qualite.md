# Règles de qualité (Silver) et porte Great Expectations

| Règle | Traitement | Volume (mai-oct. 2026) |
|---|---|---|
| MMSI hors 9 chiffres | rejet | inclus dans 5,7 % rejetés |
| Coordonnées impossibles | rejet | idem |
| Plaisance / voile (36, 37) | rejet (RGPD) | ~354 000 messages |
| Doublons (navire, horodatage) | dédoublonnage | idem |
| SOG = 102,3 ; COG = 360 ; cap = 511 ; NAVSTAT = 15 | valeur -> NULL | 0,16 % SOG manquante |
| Type / dimensions absents du message | propagation des données statiques du navire | type connu à 96,5 % |
| Saut de position (> 60 nœuds implicites) | marqué `is_jump`, exclu des KPI, gardé pour les anomalies | 0,02 % |

La porte de qualité (`python -m ais.quality`) contient 15 attentes, dont 8 bloquantes : si l'une échoue,
le DAG Airflow s'arrête avant la couche Gold et les tableaux de bord gardent les dernières données valides.
