# Config Superset lokal (profile compose `bi`). Metadata Superset disimpan di SQLite dalam volume.
import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = "sqlite:////app/superset_home/superset.db?check_same_thread=false"
FEATURE_FLAGS = {"DASHBOARD_NATIVE_FILTERS": True}
