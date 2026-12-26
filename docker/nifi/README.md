# Flux NiFi (ingestion)

`deploy_flow.py` crée les deux flux dans NiFi par l'API REST. `ais.cmd tempsreel` le lance tout seul, et il peut être relancé
sans créer de doublon. Interface : https://localhost:8443/nifi

1. **AIS - Rejeu historique** : `ListFile` (surveille `landing/rejeu`) -> `FetchFile` -> `SplitText` -> `ControlRate`
   (250 messages par seconde) -> `PublishKafkaRecord_2_6`. Le fichier vient de `streaming/make_replay.py`.
2. **AIS - Temps reel aisstream.io** : `ConnectWebSocket` -> `ReplaceText` (message d'abonnement : clé et zone) ->
   `PutWebSocket` ; les messages reçus passent par `JoltTransformJSON` (schéma bronze) puis `PublishKafkaRecord_2_6`.
   La reconnexion est automatique. Le flux ne démarre que si `AISSTREAM_API_KEY` est renseignée dans `.env`.

Les deux publient dans le topic `ais.raw`, avec le MMSI comme clé.

`streaming/aisstream_producer.py` fait la même chose que NiFi en Python : c'est un secours pour le développement.
Lignage : NiFi Provenance garde la trace de chaque message ; la colonne `_source_file` de la table bronze la prolonge.
