import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
# Métadonnées de Superset (comptes, tableaux de bord) dans PostgreSQL : conservées entre deux lancements.
SQLALCHEMY_DATABASE_URI = f"postgresql+psycopg2://ais:{os.environ['AIS_PG_PASSWORD']}@postgres:5432/superset"
BABEL_DEFAULT_LOCALE = "fr"
LANGUAGES = {"fr": {"flag": "fr", "name": "Français"}, "en": {"flag": "us", "name": "English"}}
