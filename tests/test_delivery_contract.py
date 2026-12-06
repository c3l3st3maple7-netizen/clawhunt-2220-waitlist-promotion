"""Delivery contract: fictional data, no network, no client name, docs present."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from app.waitlist.config import ConfigError, cutoff_minutes, scan_interval_seconds

ROOT = Path(__file__).resolve().parents[1]
SUFFIXES = {".py", ".md", ".json", ".ini", ".txt", ".mako"}
APP_FILES = [path for path in (ROOT / "app").rglob("*.py")]


def _text_files() -> list[Path]:
    files = []
    for path in ROOT.rglob("*"):
        if path.is_file() and path.suffix in SUFFIXES and ".git" not in path.parts:
            if path.name.startswith(".") or path == Path(__file__).resolve():
                continue
            files.append(path)
    return files


def test_no_network_client_in_the_worker():
    forbidden = re.compile(r"^\s*(import|from)\s+(socket|requests|httpx|urllib3|aiohttp)\b", re.MULTILINE)
    for path in APP_FILES:
        assert not forbidden.search(path.read_text(encoding="utf-8")), path


def test_redis_is_only_reached_through_the_queue_adapter():
    """Only the queue adapter knows the driver; everything else takes a client object."""
    pattern = re.compile(r"^\s*(?:import redis\b|from redis\b)", re.MULTILINE)
    readers = [path.name for path in APP_FILES if pattern.search(path.read_text(encoding="utf-8"))]
    assert readers == ["queue.py"]


def test_environment_is_read_in_one_place():
    """``config.py`` is the only module that reads the environment."""
    readers = [path.name for path in APP_FILES if "os.environ" in path.read_text(encoding="utf-8")]
    assert readers == ["config.py"]


def test_no_contact_details_in_the_fixtures():
    pattern = re.compile(r"1[3-9]\d{9}|[\w.+-]+@[\w-]+\.[\w.]+")
    for path in _text_files():
        assert not pattern.search(path.read_text(encoding="utf-8")), path


def test_no_client_name_anywhere():
    for path in _text_files():
        text = path.read_text(encoding="utf-8")
        for needle in ("会员空间平台有限公司", "XX集团", "某某", "Alibaba", "腾讯"):
            assert needle not in text, f"{needle} in {path}"


def test_readme_covers_run_test_and_deployment():
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    for needle in ("pytest", "signup.promoted", "waitlist.expired", "WAITLIST_PROMOTE_CUTOFF_MINUTES", "部署"):
        assert needle in readme, needle


def test_event_format_doc_exists():
    doc = (ROOT / "docs" / "event-format.md").read_text(encoding="utf-8")
    for needle in ("signup.cancelled", "event.capacity_increased", "signup.promoted", "waitlist.expired", "message_id"):
        assert needle in doc, needle


def test_delivery_artefacts_exist():
    for name in ("demo.txt", "pytest-log.txt", "acceptance.md"):
        path = ROOT / "deliver" / name
        assert path.exists() and path.stat().st_size > 0, name


def test_requirements_pin_the_documented_stack():
    requirements = (ROOT / "requirements.txt").read_text(encoding="utf-8")
    for needle in ("SQLAlchemy", "alembic", "pytest", "psycopg"):
        assert needle in requirements, needle


def test_cutoff_environment_is_validated(monkeypatch):
    monkeypatch.setenv("WAITLIST_PROMOTE_CUTOFF_MINUTES", "not-a-number")
    with pytest.raises(ConfigError):
        cutoff_minutes()
    monkeypatch.setenv("WAITLIST_PROMOTE_CUTOFF_MINUTES", "-5")
    with pytest.raises(ConfigError):
        cutoff_minutes()
    monkeypatch.setenv("WAITLIST_PROMOTE_CUTOFF_MINUTES", "90")
    assert cutoff_minutes() == 90


def test_scan_interval_defaults_to_five_minutes(monkeypatch):
    monkeypatch.delenv("WAITLIST_SCAN_INTERVAL_SECONDS", raising=False)
    assert scan_interval_seconds() == 300
