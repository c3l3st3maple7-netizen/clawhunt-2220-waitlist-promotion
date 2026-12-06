"""The documented entry points run and print what the README promises."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _run(*args: str) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, "-m", "app.waitlist.cli", *args], cwd=ROOT, capture_output=True, text=True)


def test_demo_runs_without_a_database():
    result = _run("demo")
    assert result.returncode == 0, result.stderr
    out = result.stdout
    assert "capacity 10" in out
    assert "demo-cancel-1: promoted 1" in out
    assert "duplicate=True promoted=0" in out
    assert "inside the cutoff): promoted 0, expired 3" in out
    assert "signup.promoted" in out and "waitlist.expired" in out


def test_demo_writes_nothing_to_stderr_on_a_clean_run():
    result = _run("demo")
    assert "Traceback" not in result.stderr


def test_sweep_refuses_to_run_without_a_database(monkeypatch):
    """A sweep against an implicit in-memory database would look successful and do nothing."""
    monkeypatch.delenv("DATABASE_URL", raising=False)
    result = _run("sweep")
    assert result.returncode == 2
    assert "DATABASE_URL" in result.stderr
    assert "Traceback" not in result.stderr


def test_sweep_with_an_empty_database_reports_no_events(tmp_path, monkeypatch):
    url = f"sqlite+pysqlite:///{tmp_path / 'sweep.db'}"
    monkeypatch.setenv("DATABASE_URL", url)
    # create the schema first
    from sqlalchemy import create_engine

    from app.waitlist.models import Base

    engine = create_engine(url)
    Base.metadata.create_all(engine)
    engine.dispose()

    result = _run("sweep")
    assert result.returncode == 0, result.stderr
    assert '"results": []' in result.stdout.replace(" ", " ").replace('"results":[]', '"results": []')


def test_the_consumer_entry_point_refuses_without_redis(monkeypatch):
    monkeypatch.delenv("REDIS_URL", raising=False)
    monkeypatch.delenv("WAITLIST_ORG_ID", raising=False)
    monkeypatch.delenv("DATABASE_URL", raising=False)
    result = subprocess.run(
        [sys.executable, "-m", "app.waitlist.worker", "--once"],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 2
    assert "DATABASE_URL" in result.stderr or "REDIS_URL" in result.stderr
