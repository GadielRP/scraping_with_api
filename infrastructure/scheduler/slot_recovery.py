"""Startup catch-up policy and slot watermark guard for periodic pre-start runs."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
from threading import Lock
from typing import Protocol

logger = logging.getLogger(__name__)

DEFAULT_PRE_START_WATERMARK_PATH = Path("data/runtime/pre_start_slot_watermark.json")


class SlotWatermarkStore(Protocol):
    """Durable storage contract for the latest completed slot timestamp (UTC)."""

    def read(self) -> datetime | None: ...

    def write(self, slot: datetime) -> None: ...


class JsonFileSlotWatermarkStore:
    """Atomic JSON file persistence for a single UTC slot watermark."""

    def __init__(self, path: Path = DEFAULT_PRE_START_WATERMARK_PATH):
        self._path = Path(path)
        self._lock = Lock()

    def read(self) -> datetime | None:
        with self._lock:
            return self._read_unlocked()

    def write(self, slot: datetime) -> None:
        utc_slot = _as_utc(slot)
        with self._lock:
            existing = self._read_unlocked()
            if existing is not None and utc_slot <= existing:
                return
            self._path.parent.mkdir(parents=True, exist_ok=True)
            tmp_path = self._path.with_suffix(f"{self._path.suffix}.tmp.{os.getpid()}")
            payload = {"last_completed_slot": utc_slot.isoformat()}
            try:
                tmp_path.write_text(json.dumps(payload), encoding="utf-8")
                os.replace(tmp_path, self._path)
            except OSError:
                logger.warning("Failed to persist pre_start watermark path=%s", self._path, exc_info=True)
                try:
                    tmp_path.unlink(missing_ok=True)
                except OSError:
                    pass

    def _read_unlocked(self) -> datetime | None:
        if not self._path.exists():
            return None
        try:
            data = json.loads(self._path.read_text(encoding="utf-8"))
            raw = data.get("last_completed_slot")
            if not isinstance(raw, str):
                return None
            return _as_utc(datetime.fromisoformat(raw))
        except (OSError, ValueError, TypeError, AttributeError):
            logger.warning("Ignoring unreadable pre_start watermark path=%s", self._path)
            return None


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def resolve_startup_catchup_slot(
    now: datetime,
    interval_minutes: int,
    grace_seconds: int,
    last_completed_slot: datetime | None,
) -> datetime | None:
    """Return the most recent slot if it falls within the startup grace window and has not completed."""
    if interval_minutes < 1 or grace_seconds < 1:
        return None
    utc_now_dt = _as_utc(now)
    # Match schedule.Scheduler.every().hour.at(":MM"), which aligns slots on system-local minutes.
    local_now = utc_now_dt.astimezone()
    slot_minute = (local_now.minute // interval_minutes) * interval_minutes
    current_slot = local_now.replace(minute=slot_minute, second=0, microsecond=0).astimezone(timezone.utc)

    elapsed_seconds = (utc_now_dt - current_slot).total_seconds()
    if elapsed_seconds < 0 or elapsed_seconds > grace_seconds:
        return None
    if last_completed_slot is not None and current_slot <= _as_utc(last_completed_slot):
        return None
    return current_slot


class PreStartSlotGuard:
    """Coordinate startup catch-up eligibility, in-process deduplication, and completion watermarks."""

    def __init__(
        self,
        watermark_store: SlotWatermarkStore,
        interval_minutes: int,
        grace_seconds: int,
    ):
        self._watermark_store = watermark_store
        self._interval_minutes = interval_minutes
        self._grace_seconds = grace_seconds
        self._lock = Lock()
        self._last_dispatched_slot: datetime | None = None

    def startup_catchup_slot(self, now: datetime) -> datetime | None:
        with self._lock:
            last_completed = self._watermark_store.read()
        return resolve_startup_catchup_slot(
            now=now,
            interval_minutes=self._interval_minutes,
            grace_seconds=self._grace_seconds,
            last_completed_slot=last_completed,
        )

    def claim_slot(self, scheduled_at: datetime) -> bool:
        utc_slot = _as_utc(scheduled_at)
        with self._lock:
            if self._last_dispatched_slot is not None and utc_slot <= self._last_dispatched_slot:
                return False
            last_completed = self._watermark_store.read()
            if last_completed is not None and utc_slot <= last_completed:
                return False
            self._last_dispatched_slot = utc_slot
            return True

    def mark_completed(self, scheduled_at: datetime) -> None:
        self._watermark_store.write(_as_utc(scheduled_at))
