import os
import sys

# The recommender package is laid out with its import root under app/ and a
# generated/ package at the project root. Mirror main.py's sys.path setup.
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
APP_DIR = os.path.join(PROJECT_ROOT, "app")
for path in (PROJECT_ROOT, APP_DIR):
    if path not in sys.path:
        sys.path.insert(0, path)

# An in-memory SQLite database keeps tests hermetic. Must be set before any
# module imports shared.db.session, which reads it at import time.
os.environ.setdefault("DATABASE_URL", "sqlite:///:memory:")
os.environ.setdefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

import pytest  # noqa: E402

from shared.db.models import Base  # noqa: E402
from shared.db.session import ReplicaSession, replica_engine  # noqa: E402


@pytest.fixture()
def db_session():
    Base.metadata.create_all(replica_engine, checkfirst=True)
    session = ReplicaSession()
    try:
        yield session
    finally:
        session.close()
        Base.metadata.drop_all(replica_engine)
