# Lancer la plateforme AIS sous Windows

Tout tourne dans Docker Desktop. Tu n'installes ni Ubuntu, ni Python, ni Java, ni Spark : ils sont dans les conteneurs.
Un seul script, `ais.cmd`, fait le travail étape par étape.

## 1. Préparer le PC (une seule fois)

Il faut Windows 11 (23H2 ou plus récent) ou Windows 10 22H2, 16 Go de RAM et environ 30 Go libres sur le disque.

1. **Virtualisation.** Gestionnaire des tâches (`Ctrl+Maj+Échap`) > Performance > Processeur : la ligne « Virtualisation »
   doit indiquer « Activé ». Sinon, elle s'active dans le BIOS.
2. **Moteur WSL 2.** Docker Desktop s'en sert en interne. Ouvre PowerShell **en administrateur** et tape :
   ```powershell
   wsl --install --no-distribution
   ```
   Cette commande installe seulement le moteur, sans Ubuntu. Redémarre ensuite le PC. Si WSL est déjà là, fais `wsl --update`.
3. **Docker Desktop.** Télécharge-le sur <https://www.docker.com/products/docker-desktop/> et garde les options par défaut.
   Ouvre-le et attends « Engine running » en bas à gauche.
4. **Mémoire.** Par défaut, Docker ne reçoit que la moitié de la RAM. Pour lui donner 10 Go sur un PC de 16 Go, ouvre
   `notepad $env:USERPROFILE\.wslconfig` dans PowerShell, puis colle et enregistre :
   ```ini
   [wsl2]
   memory=10GB
   ```
   (Si le fichier existe déjà, ajoute seulement la ligne `memory`.) Quitte Docker Desktop, tape `wsl --shutdown`, puis rouvre-le.

## 2. Installer la plateforme (une seule fois)

1. Décompresse `plateforme-ais-windows.zip` dans `C:\`, pour obtenir `C:\plateforme-ais`. Évite OneDrive, qui ralentit tout.
   Le jeu de données est déjà dans le dossier `landing`.
2. Ouvre PowerShell (pas besoin d'être administrateur) :
   ```powershell
   cd C:\plateforme-ais
   .\ais.cmd verifier
   .\ais.cmd installer
   ```

`installer` crée les mots de passe dans `.env`, puis télécharge et construit les images. Compte 15 à 40 minutes selon la
connexion. En cas de coupure, relance la même commande : elle reprend.

Tu peux aussi double-cliquer sur `ais.cmd` pour avoir un menu.

## 3. Lancer, étape par étape

| Commande | Ce qui se passe | Critère du cahier des charges |
|---|---|---|
| `.\ais.cmd batch` | Airflow enchaîne Bronze, Silver, qualité, Gold, cube, modèles et publication | Delta, Great Expectations, cube Spark SQL, MLlib, Airflow, MLflow |
| `.\ais.cmd dashboards` | Crée et ouvre le tableau de bord métier | Superset |
| `.\ais.cmd tempsreel` | NiFi rejoue une journée dans Kafka, Spark la traite, Grafana l'affiche | NiFi, Kafka, Structured Streaming, Grafana |
| `.\ais.cmd catalogue` | Publie tables, étiquettes RGPD, lignage et glossaire | OpenMetadata, RGPD |
| `.\ais.cmd acces` | Affiche les adresses et les mots de passe | |

Commence par `batch`, qui dure environ 16 minutes avec 4 processeurs (compte plus sur un PC portable) : les tableaux de bord et le catalogue lisent ses résultats. `.\ais.cmd tout` fait l'ensemble à la suite.

Chaque étape arrête les services des autres pour tenir dans la mémoire du PC. Les données restent : tu peux revenir à une
étape quand tu veux. Mémoire mesurée : environ 4 Go pour `batch` et pour `tempsreel`, 2 Go pour `catalogue`.

**Ce que tu dois voir**

- **Airflow** (<http://localhost:8080>) : toutes les cases vertes. `quality_gate` est la porte Great Expectations.
- **MLflow** (<http://localhost:5000>) : les expériences `ais_wait_time` et `ais_anomalies`, avec leurs métriques.
- **Superset** (<http://localhost:8088>) : quatre onglets, Congestion, Escales et cube, Anomalies, Trafic.
- **NiFi** (<https://localhost:8443/nifi>) : le navigateur signale un certificat local, clique sur « Avancé » puis « Continuer ».
  Les deux flux sont dans deux groupes, double-clique pour les ouvrir. Sans clé aisstream.io, le second reste arrêté.
- **Grafana** (<http://localhost:3000/d/ais-live>) : les courbes se remplissent pendant 2 à 3 minutes.
- **OpenMetadata** (<http://localhost:8585>) : Explore > `ais_lakehouse`. L'onglet Lineage d'une table montre son origine.

Le KMeans a 3 groupes fixés dans le code (`AIS_KMEANS_K` dans `src/ais/ml_anomalies.py`), avec le meilleur de 10 tirages
initiaux. Il signale environ 1 % des navire-jours : 945 dans le rapport, 942 sur le PC Windows, dont 941 en commun.

## 4. Passer au vrai temps réel (facultatif)

Sans clé, le temps réel est une journée historique rejouée. Pour les vrais navires :

1. Crée une clé gratuite sur <https://aisstream.io>.
2. Ouvre `.env` avec le Bloc-notes et complète la ligne `AISSTREAM_API_KEY=`.
3. Relance `.\ais.cmd tempsreel`. NiFi démarre alors aussi le flux « Temps reel aisstream.io ».

## 5. Pendant et après la démo

```powershell
.\ais.cmd etat        # conteneurs en marche et mémoire utilisée
.\ais.cmd tests       # tests unitaires des règles métier
.\ais.cmd arreter     # tout arrêter, sans rien perdre
.\ais.cmd supprimer   # effacer conteneurs et données calculées (demande confirmation)
```

La veille de la soutenance, lance une fois toutes les étapes. Le jour même, n'exécute en direct que `tempsreel`, puis
`dashboards` : `batch` est trop long pour une démo.

## 6. En cas de problème

| Message ou symptôme | Solution |
|---|---|
| « Docker Desktop ne répond pas » | Ouvre Docker Desktop, attends « Engine running », relance |
| « Ports déjà utilisés » | Change le port indiqué dans `.env` (par exemple `PORT_AIRFLOW=8090`), relance |
| « Jeu de données absent » ou taille différente | Remets `ais_maroc_2026-05_2026-10.parquet` (153 Mo) dans `landing` |
| Une case rouge dans Airflow | Clique dessus puis « Logs ». Si le texte contient `OutOfMemory`, `Killed` ou `exit code -9`, augmente la mémoire (partie 1, point 4) |
| Téléchargement interrompu | Relance `.\ais.cmd installer` |
| Courbes vides dans Grafana | Attends 2 minutes, puis vérifie que la période en haut à droite est « Last 24 hours » |
| Mot de passe refusé après avoir modifié `.env` | Les mots de passe sont fixés au premier lancement. Remets l'ancien, ou fais `.\ais.cmd supprimer` puis relance les étapes |

Pour voir le détail d'un service : `docker compose logs airflow` (ou `nifi`, `superset`, `openmetadata`, `speed-layer`).
