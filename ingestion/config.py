
import os
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import create_engine

PROJECT_ROOT = Path(__file__).resolve().parent.parent

load_dotenv(PROJECT_ROOT / ".env")

DATABASE_URL = os.getenv("DATABASE_URL")
AUDIT_DATABASE_URL = os.getenv("AUDIT_DATABASE_URL")

if not DATABASE_URL:
    raise ValueError("DATABASE_URL is missing from .env")

if not AUDIT_DATABASE_URL:
    raise ValueError("AUDIT_DATABASE_URL is missing")

engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True
)

audit_engine = create_engine(
    AUDIT_DATABASE_URL,
    pool_pre_ping=True,
    pool_recycle=3600,
)
