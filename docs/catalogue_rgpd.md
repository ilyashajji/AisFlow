# Catalogue de données et conformité RGPD / loi 09-08

## Glossaire et étiquettes (OpenMetadata)
| Table | Couche | Propriétaire | Étiquettes | Rétention |
|---|---|---|---|---|
| bronze.ais_positions | Bronze | Ingestion | `PII.Indirect` (MMSI, nom, indicatif) | 90 jours |
| bronze.ais_stream | Bronze | Ingestion | `PII.Indirect` | 7 jours |
| silver.ais_positions | Silver | Data engineering | `Pseudonymisé` | 2 ans |
| gold.port_status_reconciled | Gold | Analytique | `Agrégé` | 2 ans |
| gold.* | Gold | Analytique | `Agrégé`, `Non personnel` sauf anomalies (`Pseudonymisé`) | 2 ans |

Lignage : NiFi provenance -> `_source_file` (bronze) -> Delta history (`DESCRIBE HISTORY`) -> OpenMetadata (ingestion Delta Lake).

## Analyse des données personnelles
- **MMSI, nom, indicatif d'appel** : identifient un navire ; pour les navires de plaisance et de pêche artisanale, ils peuvent
  désigner une personne physique => donnée personnelle indirecte.
- **Mesures** :
  1. Exclusion des types 36 (voilier) et 37 (plaisance) dès la couche Silver.
  2. MMSI remplacé par `SHA-256(sel || MMSI)` ; le sel est un secret (variable `AIS_MMSI_SALT`, coffre Airflow), jamais versionné.
  3. Indicatif d'appel supprimé ; nom conservé uniquement pour cargo / tanker / passagers (actifs commerciaux publics).
  4. Rôle `bi_reader` en lecture seule sur le schéma `ais_gold` uniquement (moindre privilège).
  5. Rétention limitée du Bronze brut (90 jours) ; purge par `VACUUM` Delta.
- **Base légale** : intérêt légitime (étude de la congestion portuaire), données diffusées publiquement par obligation
  réglementaire (SOLAS), finalité compatible ; registre des traitements tenu par l'équipe.
- **Droits** : sans le sel, la pseudonymisation n'est pas réversible ; une demande d'opposition se traite en ajoutant
  le MMSI à une liste d'exclusion appliquée au Silver.
