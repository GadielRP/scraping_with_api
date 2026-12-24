"""TEMPORARY: fix markets stored under the wrong canonical type. Remove after use.

Import the 2026-12-23 catalog first: rows are selected through market_source_mappings.

--step hockey
    22 regulation totals stored as type 14 that already have their type 12 twin: deleted.
    11 regulation totals stored as type 14 without a twin: moved to type 12.
    15 bet365 hockey markets with choices 1/x/2 stored as type 5: moved to type 1.
--step baseball
    Run lines stored as type 27 before 2026-09-03, when type 28 did not exist: 8 that already have
    their type 28 twin are deleted and 71 are moved to type 28.
--step hockey-live
    788 live SofaScore hockey markets stored as types 5 and 12 before 2026-09-21, when the
    provider's Match period was read as regulation time: deleted, live odds are not covered.
--step to-qualify
    198 football markets of OddsPapi market 10728 stored as type 8: moved to type 41.

Without --commit it only reports. With --commit it saves the affected rows to
data/backfills/canonical_periods/ and writes in one transaction. It aborts when a count is not
the expected one or a market would collide with an existing one of the target type.

    python -m scripts.maintenance.canonical.tmp_fix_oddspapi_market_types --step hockey
    python -m scripts.maintenance.canonical.tmp_fix_oddspapi_market_types --step hockey --commit
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from sqlalchemy import text

from infrastructure.persistence.database import db_manager
from modules.jobs.view_refresh.run_view_refresh import run_view_refresh
from shared.temporal import utc_now

BACKUP_DIRECTORY = Path(__file__).resolve().parents[3] / "data" / "backfills" / "canonical_periods"

# Markets stored under one type whose OddsPapi quotes are mapped to another one.
MISMAPPED = """
    SELECT m.market_id
    FROM markets m
    LEFT JOIN markets t
      ON t.event_id = m.event_id AND t.bookie_id = m.bookie_id
     AND t.market_type_id = {mapped} AND t.is_live = m.is_live
     AND t.line_value IS NOT DISTINCT FROM m.line_value
    WHERE m.market_type_id = {stored} AND t.market_id IS {twin}
      AND EXISTS (SELECT 1 FROM market_choices c JOIN market_choice_quotes q USING (choice_id)
                  JOIN market_source_mappings z
                    ON z.source = 'oddspapi' AND z.source_market_id = q.source_market_id
                  WHERE c.market_id = m.market_id AND q.source = 'oddspapi' AND z.market_type_id = {mapped})
      AND NOT EXISTS (SELECT 1 FROM market_choices c JOIN market_choice_quotes q USING (choice_id)
                      WHERE c.market_id = m.market_id AND q.source <> 'oddspapi')
    ORDER BY 1"""

THREE_WAY_HOCKEY = """
    SELECT m.market_id
    FROM markets m JOIN events e ON e.id = m.event_id
    WHERE m.market_type_id = 5 AND m.bookie_id = 3 AND NOT m.is_live AND e.sport = 'Ice hockey'
      AND (SELECT array_agg(c.choice_name ORDER BY c.choice_name)
           FROM market_choices c WHERE c.market_id = m.market_id) = ARRAY['1', '2', 'x']
    ORDER BY 1"""

LIVE_HOCKEY = """
    SELECT m.market_id
    FROM markets m JOIN events e ON e.id = m.event_id
    WHERE m.is_live AND m.bookie_id = 1 AND m.market_type_id IN (5, 12) AND e.sport = 'Ice hockey'
    ORDER BY 1"""

TO_QUALIFY = """
    SELECT m.market_id
    FROM markets m JOIN market_choices c USING (market_id) JOIN market_choice_quotes q USING (choice_id)
    WHERE m.market_type_id = 8
    GROUP BY 1
    HAVING bool_and(q.source = 'oddspapi' AND q.source_market_id = '10728')
    ORDER BY 1"""

# step -> (label, selection, expected markets, target type or None to delete)
STEPS = {
    "hockey": (
        ("duplicated regulation totals", MISMAPPED.format(stored=14, mapped=12, twin="NOT NULL"), 22, None),
        ("regulation totals", MISMAPPED.format(stored=14, mapped=12, twin="NULL"), 11, 12),
        ("three-way hockey results", THREE_WAY_HOCKEY, 15, 1),
    ),
    "baseball": (
        ("duplicated run lines", MISMAPPED.format(stored=27, mapped=28, twin="NOT NULL"), 8, None),
        ("run lines", MISMAPPED.format(stored=27, mapped=28, twin="NULL"), 71, 28),
    ),
    "hockey-live": (("live hockey markets", LIVE_HOCKEY, 788, None),),
    "to-qualify": (("to qualify", TO_QUALIFY, 198, 41),),
}

COLLISIONS = """
    SELECT m.market_id FROM markets m JOIN markets t
      ON t.event_id = m.event_id AND t.bookie_id = m.bookie_id AND t.is_live = m.is_live
     AND t.line_value IS NOT DISTINCT FROM m.line_value AND t.market_type_id = :target
    WHERE m.market_id = ANY(:ids)"""

BACKUP = {
    "markets": "SELECT to_jsonb(m) FROM markets m WHERE market_id = ANY(:ids)",
    "market_choices": "SELECT to_jsonb(c) FROM market_choices c WHERE market_id = ANY(:ids)",
    "market_choice_quotes": """SELECT to_jsonb(q) FROM market_choice_quotes q
        JOIN market_choices c USING (choice_id) WHERE c.market_id = ANY(:ids)""",
    "market_choice_snapshots": """SELECT to_jsonb(s) FROM market_choice_snapshots s
        JOIN market_choice_quotes q USING (quote_id)
        JOIN market_choices c USING (choice_id) WHERE c.market_id = ANY(:ids)""",
}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--step", choices=STEPS, required=True)
    parser.add_argument("--commit", action="store_true", help="Write the changes.")
    args = parser.parse_args()

    url = db_manager.engine.url
    print(f"Database: {url.host}:{url.port}/{url.database}")

    # One transaction: any error rolls back every change of the step.
    with db_manager.get_session() as session:
        plan, problems = [], []
        for label, selection, expected, target in STEPS[args.step]:
            ids = list(session.execute(text(selection)).scalars())
            action = "delete" if target is None else f"move to type {target}"
            print(f"  {label}: {len(ids)} markets (expected {expected}) -> {action}")
            if len(ids) != expected:
                problems.append(f"{label}: {len(ids)} markets instead of {expected}")
            if target is not None:
                collisions = list(session.execute(text(COLLISIONS), {"ids": ids, "target": target}).scalars())
                if collisions:
                    problems.append(f"{label}: type {target} already exists for {collisions}")
            plan.append((ids, target))
        if problems:
            raise SystemExit("Aborted, nothing written:\n  " + "\n  ".join(problems))

        affected = {"ids": [market_id for ids, _ in plan for market_id in ids]}
        backup = {table: list(session.execute(text(sql), affected).scalars()) for table, sql in BACKUP.items()}
        print("  affected rows: " + ", ".join(f"{table}={len(rows)}" for table, rows in backup.items()))
        if not args.commit:
            print("Dry run: nothing written.")
            return

        BACKUP_DIRECTORY.mkdir(parents=True, exist_ok=True)
        path = BACKUP_DIRECTORY / f"{utc_now():%Y%m%dT%H%M%S}_{args.step}_market_types.json"
        path.write_text(json.dumps(backup), encoding="utf-8")
        print(f"Backup: {path}")

        for ids, target in plan:
            sql = (
                "DELETE FROM markets WHERE market_id = ANY(:ids)" if target is None
                else "UPDATE markets SET market_type_id = :target WHERE market_id = ANY(:ids)"
            )
            params = {"ids": ids} if target is None else {"ids": ids, "target": target}
            changed = session.execute(text(sql), params).rowcount
            if changed != len(ids):
                raise RuntimeError(f"{changed} rows changed instead of {len(ids)}")

    print("Committed.")
    print(f"View refresh: {run_view_refresh(force=True, request=True)}")


if __name__ == "__main__":
    main()
