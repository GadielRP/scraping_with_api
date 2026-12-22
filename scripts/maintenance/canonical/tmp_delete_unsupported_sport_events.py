"""TEMPORARY: delete events whose sport is outside SUPPORTED_SPORTS. Remove after use.

The database (DATABASE_URL) and the sports to keep (SUPPORTED_SPORTS) come from Config, so
the same command works locally and in production. Results, markets, choices, quotes,
snapshots, source mappings and prediction logs go with each event through ON DELETE CASCADE.

Running it DELETES. Add --dry-run to report only:

    python -m scripts.maintenance.canonical.tmp_delete_unsupported_sport_events --dry-run
    python -m scripts.maintenance.canonical.tmp_delete_unsupported_sport_events
"""

from __future__ import annotations

import argparse

from sqlalchemy import bindparam, text

from infrastructure.persistence.database import db_manager
from modules.jobs.view_refresh.run_view_refresh import run_view_refresh
from modules.sports.catalog import configured_sport_ids, is_supported_sport_name

EVENTS = "SELECT id FROM events WHERE sport IN :sports"
COUNTS = {
    "results": f"SELECT count(*) FROM results WHERE event_id IN ({EVENTS})",
    "event_source_mappings": f"SELECT count(*) FROM event_source_mappings WHERE event_id IN ({EVENTS})",
    "prediction_logs": f"SELECT count(*) FROM prediction_logs WHERE event_id IN ({EVENTS})",
    "markets": f"SELECT count(*) FROM markets WHERE event_id IN ({EVENTS})",
    "market_choice_snapshots": f"""
        SELECT count(*) FROM market_choice_snapshots
        JOIN market_choice_quotes USING (quote_id)
        JOIN market_choices USING (choice_id)
        JOIN markets USING (market_id)
        WHERE event_id IN ({EVENTS})""",
}


def _with_sports(sql: str):
    return text(sql).bindparams(bindparam("sports", expanding=True))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true", help="Report without deleting.")
    args = parser.parse_args()

    url = db_manager.engine.url
    print(f"Database: {url.host}:{url.port}/{url.database}")

    supported = configured_sport_ids()  # Config.SUPPORTED_SPORTS
    if not supported:
        parser.error("SUPPORTED_SPORTS is empty; every event would be deleted")
    print(f"Supported: {', '.join(sorted(supported))}")

    # One transaction: any error rolls back the whole deletion.
    with db_manager.get_session() as session:
        rows = session.execute(
            text("SELECT sport, count(*) FROM events WHERE sport IS NOT NULL GROUP BY 1 ORDER BY 2 DESC")
        ).all()
        targets = [(sport, count) for sport, count in rows if not is_supported_sport_name(sport)]
        if not targets:
            print("Nothing to delete.")
            return
        for sport, count in targets:
            print(f"  {sport}: {count} events")
        params = {"sports": [sport for sport, _ in targets]}
        print(f"  TOTAL events: {sum(count for _, count in targets)}")
        for table, sql in COUNTS.items():
            print(f"  {table}: {session.execute(_with_sports(sql), params).scalar()}")

        if args.dry_run:
            print("Dry run: nothing deleted.")
            return
        deleted = session.execute(
            _with_sports("DELETE FROM events WHERE sport IN :sports"), params
        ).rowcount

    print(f"Deleted {deleted} events.")
    print(f"View refresh: {run_view_refresh(force=True, request=True)}")


if __name__ == "__main__":
    main()
