"""Engine and session helpers. The URL comes from ``DATABASE_URL`` only."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

from sqlalchemy import create_engine
from sqlalchemy.orm import Session, sessionmaker

from .waitlist import config
from .waitlist.models import Base


def database_url(*, required: bool = False) -> str:
    return config.database_url(required=required)


def make_engine(url: str | None = None):
    target = url or database_url()
    if target.startswith("sqlite"):
        return create_engine(target, future=True, connect_args={"check_same_thread": False})
    # The isolation level is set explicitly instead of relying on a server default:
    # the promotion correctness argument is written against READ COMMITTED (README).
    return create_engine(target, future=True, pool_pre_ping=True, isolation_level=config.isolation_level())


def make_session_factory(engine) -> sessionmaker[Session]:
    return sessionmaker(bind=engine, expire_on_commit=False, future=True)


def create_all(engine) -> None:
    Base.metadata.create_all(engine)


@contextmanager
def session_scope(factory: sessionmaker[Session]) -> Iterator[Session]:
    session = factory()
    try:
        yield session
        session.commit()
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()
