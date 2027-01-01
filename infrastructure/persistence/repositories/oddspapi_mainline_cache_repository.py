"""Persistence helpers for OddsPapi mainLine outcome cache."""

from __future__ import annotations

import logging
from datetime import timedelta

from infrastructure.persistence.database import db_manager
from infrastructure.persistence.models import OddspapiMainlineOutcomeCache
from modules.oddspapi.format_utils import normalize_source_id
from shared.temporal import utc_now

logger = logging.getLogger(__name__)


class OddspapiMainlineCacheRepository:
    """Upsert and query mainLine outcomes captured from OddsPapi /odds."""

    _UNIQUE_INDEX_ELEMENTS = (
        "event_id",
        "bookmaker_slug",
        "source_market_id",
        "source_outcome_id",
    )

    @staticmethod
    def _normalize_outcome_row(
        event_id: int,
        fixture_id: str,
        source_sport_id: str | None,
        outcome: dict,
        *,
        captured_at,
        minutes_until_start: int | None,
    ) -> dict | None:
        bookmaker_slug = str(outcome.get("bookmaker_slug") or "").strip().lower()
        source_market_id = normalize_source_id(outcome.get("source_market_id"))
        source_outcome_id = normalize_source_id(outcome.get("source_outcome_id"))
        if not bookmaker_slug or source_market_id is None or source_outcome_id is None:
            return None

        canonical_market_key = outcome.get("canonical_market_key")
        if canonical_market_key is not None:
            canonical_market_key = str(canonical_market_key).strip() or None

        return {
            "event_id": int(event_id),
            "fixture_id": str(fixture_id),
            "source_sport_id": (
                normalize_source_id(source_sport_id)
                if source_sport_id is not None
                else None
            ),
            "bookmaker_slug": bookmaker_slug,
            "source_market_id": source_market_id,
            "source_outcome_id": source_outcome_id,
            "canonical_market_key": canonical_market_key,
            "is_exchange": bool(outcome.get("is_exchange")),
            "captured_at": captured_at,
            "minutes_until_start": minutes_until_start,
        }

    @staticmethod
    def save_mainline_outcomes(
        event_id: int,
        fixture_id: str,
        source_sport_id: str | None,
        mainline_outcomes: list[dict],
        *,
        captured_at=None,
        minutes_until_start: int | None = None,
    ) -> int:
        """Replace one event's cached current main lines per bookmaker.

        ``captured_at`` defaults to now; backfills pass the original capture time.
        ``minutes_until_start`` is the key moment that triggered the /odds request.
        Historical reference rows are kept; they have their own writer.
        """
        captured_at = captured_at or utc_now()
        rows: list[dict] = []
        seen: set[tuple[str, str, str]] = set()
        for outcome in mainline_outcomes or []:
            if not isinstance(outcome, dict):
                continue
            row = OddspapiMainlineCacheRepository._normalize_outcome_row(
                event_id,
                fixture_id,
                source_sport_id,
                outcome,
                captured_at=captured_at,
                minutes_until_start=minutes_until_start,
            )
            if row is None:
                continue
            key = (
                row["bookmaker_slug"],
                row["source_market_id"],
                row["source_outcome_id"],
            )
            if key in seen:
                continue
            seen.add(key)
            rows.append(row)

        if not rows:
            return 0

        bookmaker_slugs = {row["bookmaker_slug"] for row in rows}

        try:
            with db_manager.get_session() as session:
                session.query(OddspapiMainlineOutcomeCache).filter(
                    OddspapiMainlineOutcomeCache.event_id == int(event_id),
                    OddspapiMainlineOutcomeCache.bookmaker_slug.in_(list(bookmaker_slugs)),
                    OddspapiMainlineOutcomeCache.historical_reference.is_(False),
                ).delete(synchronize_session=False)

                session.add_all([OddspapiMainlineOutcomeCache(**row) for row in rows])
            return len(rows)
        except Exception as exc:
            logger.error(
                "Error saving Oddspapi mainline cache event_id=%s fixture_id=%s: %s",
                event_id,
                fixture_id,
                exc,
            )
            return 0

    @staticmethod
    def save_historical_reference_outcomes(
        event_id: int,
        fixture_id: str,
        source_sport_id: str | None,
        reference_outcomes: list[dict],
        evaluated_families: list[tuple[str, str]] | tuple[tuple[str, str], ...],
    ) -> int:
        """Replace the Historical Reference Line rows of each evaluated family.

        ``evaluated_families`` holds ``(bookmaker_slug, canonical_market_key)``
        pairs; a family evaluated without a reference loses its old one. Rows
        take ``minutes_until_start`` from the bookmaker's /odds rows, because
        recovery runs hours later and has no key moment of its own.
        """
        families = {(str(slug).strip().lower(), str(key)) for slug, key in evaluated_families or ()}
        if not families:
            return 0
        captured_at = utc_now()
        rows = []
        for outcome in reference_outcomes or []:
            row = OddspapiMainlineCacheRepository._normalize_outcome_row(
                event_id, fixture_id, source_sport_id, outcome, captured_at=captured_at,
                minutes_until_start=None,
            )
            if row is not None and (row["bookmaker_slug"], row["canonical_market_key"]) in families:
                rows.append({**row, "historical_reference": True})
        try:
            with db_manager.get_session() as session:
                for slug, key in sorted(families):
                    session.query(OddspapiMainlineOutcomeCache).filter(
                        OddspapiMainlineOutcomeCache.event_id == int(event_id),
                        OddspapiMainlineOutcomeCache.bookmaker_slug == slug,
                        OddspapiMainlineOutcomeCache.canonical_market_key == key,
                        OddspapiMainlineOutcomeCache.historical_reference.is_(True),
                    ).delete(synchronize_session=False)
                moments = dict(
                    session.query(
                        OddspapiMainlineOutcomeCache.bookmaker_slug,
                        OddspapiMainlineOutcomeCache.minutes_until_start,
                    ).filter(
                        OddspapiMainlineOutcomeCache.event_id == int(event_id),
                        OddspapiMainlineOutcomeCache.historical_reference.is_(False),
                    ).distinct().all()
                )
                session.add_all([
                    OddspapiMainlineOutcomeCache(
                        **{**row, "minutes_until_start": moments.get(row["bookmaker_slug"])}
                    )
                    for row in rows
                ])
            return len(rows)
        except Exception as exc:
            logger.error(
                "Error saving Oddspapi historical reference cache event_id=%s fixture_id=%s: %s",
                event_id,
                fixture_id,
                exc,
            )
            return 0

    @staticmethod
    def event_ids_with_cache(event_ids: list[int] | set[int] | tuple[int, ...]) -> set[int]:
        """Return event ids that already have at least one cached mainline outcome."""
        ids = {
            int(event_id)
            for event_id in (event_ids or [])
            if event_id is not None
        }
        if not ids:
            return set()
        try:
            with db_manager.get_session() as session:
                rows = (
                    session.query(OddspapiMainlineOutcomeCache.event_id)
                    .filter(OddspapiMainlineOutcomeCache.event_id.in_(sorted(ids)))
                    .distinct()
                    .all()
                )
            return {
                int(row[0])
                for row in rows
                if row and row[0] is not None
            }
        except Exception as exc:
            logger.error(
                "Error checking Oddspapi mainline cache event_ids=%s: %s",
                sorted(ids),
                exc,
            )
            return set()

    @staticmethod
    def get_mainline_outcome_ids_by_bookmaker(
        event_id: int,
        *,
        historical_reference: bool = False,
    ) -> dict[str, set[str]]:
        """Return current main line (or, if asked, reference) outcome ids by bookmaker."""
        try:
            with db_manager.get_session() as session:
                rows = (
                    session.query(
                        OddspapiMainlineOutcomeCache.bookmaker_slug,
                        OddspapiMainlineOutcomeCache.source_outcome_id,
                    )
                    .filter(
                        OddspapiMainlineOutcomeCache.event_id == int(event_id),
                        OddspapiMainlineOutcomeCache.historical_reference.is_(historical_reference),
                    )
                    .all()
                )
            grouped: dict[str, set[str]] = {}
            for slug, outcome_id in rows:
                bookmaker = str(slug or "").strip().lower()
                normalized_outcome_id = str(outcome_id).strip() if outcome_id is not None else ""
                if not bookmaker or not normalized_outcome_id:
                    continue
                grouped.setdefault(bookmaker, set()).add(normalized_outcome_id)
            return grouped
        except Exception as exc:
            logger.error(
                "Error loading Oddspapi mainline outcome ids by bookmaker event_id=%s: %s",
                event_id,
                exc,
            )
            return {}

    @staticmethod
    def get_historical_reference_outcome_ids_by_bookmaker(event_id: int) -> dict[str, set[str]]:
        """Return Historical Reference Line outcome ids keyed by bookmaker_slug."""
        return OddspapiMainlineCacheRepository.get_mainline_outcome_ids_by_bookmaker(
            event_id, historical_reference=True,
        )

    @staticmethod
    def get_current_market_keys_by_bookmaker(event_id: int) -> dict[str, set[str]]:
        """Return the canonical market keys of the current main lines by bookmaker."""
        try:
            with db_manager.get_session() as session:
                rows = (
                    session.query(
                        OddspapiMainlineOutcomeCache.bookmaker_slug,
                        OddspapiMainlineOutcomeCache.canonical_market_key,
                    )
                    .filter(
                        OddspapiMainlineOutcomeCache.event_id == int(event_id),
                        OddspapiMainlineOutcomeCache.historical_reference.is_(False),
                        OddspapiMainlineOutcomeCache.canonical_market_key.isnot(None),
                    )
                    .distinct()
                    .all()
                )
            grouped: dict[str, set[str]] = {}
            for slug, key in rows:
                grouped.setdefault(str(slug).strip().lower(), set()).add(str(key))
            return grouped
        except Exception as exc:
            logger.error("Error loading Oddspapi current market keys event_id=%s: %s", event_id, exc)
            return {}

    @staticmethod
    def get_mainline_outcome_ids(event_id: int) -> set[str]:
        """Return set of source_outcome_id strings stored as mainline for an event."""
        grouped = OddspapiMainlineCacheRepository.get_mainline_outcome_ids_by_bookmaker(
            event_id
        )
        return {
            outcome_id
            for outcome_ids in grouped.values()
            for outcome_id in outcome_ids
        }

    @staticmethod
    def get_exchange_mainline_selections(
        event_id: int,
        exchange_bookmakers: list[str] | None,
        allowed_market_keys: list[str] | set[str] | tuple[str, ...] | None = None,
    ) -> list[dict]:
        """Return cached exchange mainline rows for historical outcome requests."""
        requested = {
            str(slug).strip().lower()
            for slug in exchange_bookmakers or []
            if str(slug).strip()
        }
        if not requested:
            return []

        normalized_allowed_keys = {
            str(key).strip()
            for key in (allowed_market_keys or [])
            if str(key).strip()
        }

        try:
            with db_manager.get_session() as session:
                query = (
                    session.query(OddspapiMainlineOutcomeCache)
                    .filter(
                        OddspapiMainlineOutcomeCache.event_id == int(event_id),
                        OddspapiMainlineOutcomeCache.is_exchange.is_(True),
                        OddspapiMainlineOutcomeCache.historical_reference.is_(False),
                        OddspapiMainlineOutcomeCache.bookmaker_slug.in_(
                            sorted(requested)
                        ),
                    )
                )
                if normalized_allowed_keys:
                    query = query.filter(
                        OddspapiMainlineOutcomeCache.canonical_market_key.in_(
                            sorted(normalized_allowed_keys)
                        )
                    )
                rows = (
                    query.order_by(
                        OddspapiMainlineOutcomeCache.bookmaker_slug,
                        OddspapiMainlineOutcomeCache.source_market_id,
                        OddspapiMainlineOutcomeCache.source_outcome_id,
                    )
                    .all()
                )
                selections: list[dict] = []
                seen: set[tuple[str, str]] = set()
                for row in rows:
                    key = (row.bookmaker_slug, row.source_outcome_id)
                    if key in seen:
                        continue
                    seen.add(key)
                    selections.append(
                        {
                            "bookmaker_slug": row.bookmaker_slug,
                            "source_market_id": row.source_market_id,
                            "source_outcome_id": row.source_outcome_id,
                            "canonical_market_key": row.canonical_market_key or "",
                        }
                    )
                return selections
        except Exception as exc:
            logger.error(
                "Error loading Oddspapi exchange mainline selections event_id=%s: %s",
                event_id,
                exc,
            )
            return []

    @staticmethod
    def purge_stale_cache(days: int = 2) -> int:
        """Purge cache entries older than N days."""
        retention_days = max(0, int(days))
        cutoff = utc_now() - timedelta(days=retention_days)
        try:
            with db_manager.get_session() as session:
                deleted = (
                    session.query(OddspapiMainlineOutcomeCache)
                    .filter(OddspapiMainlineOutcomeCache.captured_at < cutoff)
                    .delete(synchronize_session=False)
                )
            if deleted:
                logger.info(
                    "Purged %s Oddspapi mainline cache row(s) older than %s day(s)",
                    deleted,
                    retention_days,
                )
            return int(deleted or 0)
        except Exception as exc:
            logger.error("Error purging Oddspapi mainline cache: %s", exc)
            return 0
