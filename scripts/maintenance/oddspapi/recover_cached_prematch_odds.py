"""Backfill OddsPapi pre-match odds for events that have mainline cache.

Reuses the nightly recovery flow (modules/jobs/oddspapi/prematch_odds_recovery.py):
/historical-odds up to kickoff replaces, for every existing quote it returns, the
initial, the current, and all snapshots (the opening, fixed PRE_START_ODDS_MOMENTS,
and significant changes). Cached lines without stored quotes are created as the
main line. The Historical Reference Line of each family is re-evaluated from the
same response and recovered alongside, without changing the current main line.
Quotes the response does not return keep their old data and are listed in
data/backfills/oddspapi_prematch_odds/<run>_untouched_quotes.jsonl.

Deleted snapshots cannot be restored: take a backup first
(scripts/operations/canonical/backup_server.py).

With --cache-from-debug, each selected event that has a saved T-5 /odds debug
response (<event_id>_<fixture>_t_5_odds_*.json) first gets its mainline cache
rebuilt from it with the current line selection, as the T-5 job would have
built it. The capture is temporarily at T-10, so a saved T-10 response is used first.
Events given with --event-id need no cache beforehand when it is rebuilt from debug
responses or from a cache file. With --include-t1, a saved T-1 response (..._t_1_odds_*.json) is used
exactly the same way (captured one minute before kickoff) for events without a
T-5 one. Quotes of newly cached lines are created and become the main line;
events without a debug file keep their current cache.

The debug responses only exist locally. --save-cache FILE writes the rebuilt
cache to a JSON file (also in a dry run); on the server, --cache-from-file FILE
loads it instead of the debug responses before the same recovery runs there.

--save-debug-response saves every /historical-odds response with the pre-start
debug naming: debug/oddspapi/odds_responses/<sport>/<competition>/<event folder>/
<event_id>_<fixture>_t_0_historical_<bookmakers>.json (an existing file is overwritten).

Without --commit it only lists the selected fixtures (no requests, no writes).

    python -m scripts.maintenance.oddspapi.recover_cached_prematch_odds --from 2026-11-20 --to 2026-11-20
    python -m scripts.maintenance.oddspapi.recover_cached_prematch_odds --event-id 123 --commit
    python -m scripts.maintenance.oddspapi.recover_cached_prematch_odds --event-id 123 --commit --save-debug-response
    python -m scripts.maintenance.oddspapi.recover_cached_prematch_odds --from 2026-11-01 --to 2026-11-20 --cache-from-debug --commit
    python -m scripts.maintenance.oddspapi.recover_cached_prematch_odds --from 2026-08-01 --to 2026-08-31 --cache-from-debug --include-t1 --commit
    python -m scripts.maintenance.oddspapi.recover_cached_prematch_odds --from 2026-09-01 --to 2026-11-30 --cache-from-debug --save-cache exports/cache_c.json
    python -m scripts.maintenance.oddspapi.recover_cached_prematch_odds --from 2026-09-01 --to 2026-11-30 --cache-from-file cache_c.json --commit
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime, timedelta
from itertools import groupby
from pathlib import Path

REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
if str(REPOSITORY_ROOT) not in sys.path:
    sys.path.insert(0, str(REPOSITORY_ROOT))

from sqlalchemy import and_, case, func  # noqa: E402

from app.logging_setup import setup_logging  # noqa: E402
from infrastructure.persistence import database  # noqa: E402
from infrastructure.persistence.models import (  # noqa: E402
    Bookie, Event, EventSourceMapping, Market, MarketChoice, MarketChoiceQuote, MarketChoiceSnapshot,
    OddspapiMainlineOutcomeCache,
)
from infrastructure.persistence.repositories.market_mapping_repository import (  # noqa: E402
    MarketMappingRepository,
)
from infrastructure.persistence.repositories.oddspapi_mainline_cache_repository import (  # noqa: E402
    OddspapiMainlineCacheRepository,
)
from infrastructure.settings import Config  # noqa: E402
from modules.jobs.oddspapi.prematch_odds_recovery import recover_prematch_odds  # noqa: E402
from modules.jobs.pre_start_check_job.providers.oddspapi.mainline_outcome_extractor import (  # noqa: E402
    OddspapiMainlineOutcomeExtractor,
)
from modules.jobs.pre_start_check_job.providers.oddspapi.constants import (  # noqa: E402
    RESTRICTED_CAPTURE_MINUTE,
)
from modules.jobs.pre_start_check_job.providers.oddspapi.settings import (  # noqa: E402
    ODDSPAPI_PRE_START_SETTINGS,
)
from shared.temporal import local_day_bounds_utc, utc_now  # noqa: E402

REPORT_DIRECTORY = REPOSITORY_ROOT / "data" / "backfills" / "oddspapi_prematch_odds"
DEBUG_ODDS_DIRECTORY = REPOSITORY_ROOT / "debug" / "oddspapi" / "odds_responses"
CACHE_CAPTURE_MINUTES = 5
# The current capture minute (temporarily T-10) goes first, then the T-5 of older responses.
DEBUG_CAPTURE_MINUTES = tuple(dict.fromkeys((RESTRICTED_CAPTURE_MINUTE, CACHE_CAPTURE_MINUTES)))
T1_CAPTURE_MINUTES = 1


def select_cached_rows(*, from_date=None, to_date=None, event_ids=(), limit=None, require_cache=True):
    """Past events with an oddspapi fixture and a pre-kickoff cache; with require_cache=False the
    cache is optional (its bookmaker is then None), for events whose cache is about to be rebuilt."""
    mapping, cache = EventSourceMapping, OddspapiMainlineOutcomeCache
    with database.db_manager.get_session() as session:
        query = (
            session.query(Event.id, mapping.source_event_id, Event.starts_at, mapping.source_sport_id, cache.bookmaker_slug)
            .select_from(Event)
            .join(mapping, and_(mapping.event_id == Event.id, mapping.source == "oddspapi"))
        )
        query = (query.join if require_cache else query.outerjoin)(
            cache, and_(cache.event_id == Event.id, cache.fixture_id == mapping.source_event_id,
                        cache.captured_at < Event.starts_at))
        query = query.filter(Event.starts_at <= utc_now())
        if from_date:
            query = query.filter(Event.starts_at >= local_day_bounds_utc(from_date, Config.TIMEZONE)[0])
        if to_date:
            query = query.filter(Event.starts_at < local_day_bounds_utc(to_date, Config.TIMEZONE)[1])
        if event_ids:
            query = query.filter(Event.id.in_(event_ids))
        rows = query.distinct().order_by(Event.id, mapping.source_event_id).all()
    if limit is not None:
        keep = list(dict.fromkeys(row[0] for row in rows))[:limit]
        rows = [row for row in rows if row[0] in set(keep)]
    return rows


def debug_odds_payloads(fixtures, root, minutes=DEBUG_CAPTURE_MINUTES):
    """Map (event_id, fixture_id) to (response, capture minutes before kickoff) of its saved /odds
    response, trying each of `minutes` in order."""
    payloads = {}
    for (event_id, fixture_id, _kickoff, _sport), _books in fixtures:
        for capture_minutes in minutes:
            for path in sorted(Path(root).rglob(f"{event_id}_*_t_{capture_minutes}_odds_*.json")):
                try:
                    payload = json.loads(path.read_text(encoding="utf-8"))
                except (OSError, ValueError):
                    continue
                if isinstance(payload, dict) and str(payload.get("fixtureId")) == str(fixture_id):
                    payloads[(event_id, fixture_id)] = (payload, capture_minutes)
                    break
            if (event_id, fixture_id) in payloads:
                break
    return payloads


def caches_from_debug(fixtures, payloads):
    """Each event's mainline cache from its saved /odds, selected as the pre-start job does."""
    index = MarketMappingRepository.build_index(source="oddspapi", enabled_only=True)
    caches = []
    for (event_id, fixture_id, kickoff, sport), _books in fixtures:
        found = payloads.get((event_id, fixture_id))
        if found is None:
            continue
        payload, capture_minutes = found
        sport = payload.get("sportId", sport)
        outcomes = OddspapiMainlineOutcomeExtractor.extract(
            payload,
            exchange_bookmakers=Config.ODDSPAPI_PRE_START_EXCHANGE_BOOKMAKERS,
            require_active_quotes=ODDSPAPI_PRE_START_SETTINGS.require_active_quotes,
            market_mapping_index=index,
            source_sport_id=sport,
        )
        if outcomes:
            caches.append({
                "event_id": event_id, "fixture_id": fixture_id,
                "source_sport_id": None if sport is None else str(sport),
                "captured_at": (kickoff - timedelta(minutes=capture_minutes)).isoformat(),
                "minutes_until_start": capture_minutes,
                "outcomes": outcomes,
            })
    return caches


def write_cache_file(caches, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps({"events": caches}),
                    encoding="utf-8")


def caches_from_file(fixtures, path):
    """Caches of the selected fixtures from a --save-cache file."""
    selected = {(event_id, str(fixture_id)) for (event_id, fixture_id, _kickoff, _sport), _books in fixtures}
    events = json.loads(path.read_text(encoding="utf-8"))["events"]
    return [cache for cache in events if (cache["event_id"], str(cache["fixture_id"])) in selected]


def save_caches(caches):
    """Replace each event's cache per bookmaker; bookmakers without outcomes keep theirs."""
    return sum(bool(OddspapiMainlineCacheRepository.save_mainline_outcomes(
        cache["event_id"], cache["fixture_id"], cache["source_sport_id"], cache["outcomes"],
        captured_at=datetime.fromisoformat(cache["captured_at"]),
        minutes_until_start=cache.get("minutes_until_start", CACHE_CAPTURE_MINUTES),
    )) for cache in caches)


def untouched_quotes(event_ids, run_started_at):
    """Quotes with old snapshots that got nothing in this run, from bookmakers that did."""
    snapshot = MarketChoiceSnapshot
    fresh = func.sum(case((snapshot.collected_at >= run_started_at, 1), else_=0))
    with database.db_manager.get_session() as session:
        rows = (
            session.query(Market.event_id, Bookie.slug, MarketChoiceQuote.quote_id,
                          MarketChoiceQuote.source_market_id, MarketChoiceQuote.source_outcome_id,
                          MarketChoiceQuote.exchange_side, MarketChoiceQuote.exchange_level,
                          MarketChoiceQuote.main_line, func.count(snapshot.snapshot_id), fresh)
            .select_from(MarketChoiceQuote)
            .join(MarketChoice, MarketChoice.choice_id == MarketChoiceQuote.choice_id)
            .join(Market, Market.market_id == MarketChoice.market_id)
            .join(Bookie, Bookie.bookie_id == Market.bookie_id)
            .join(snapshot, snapshot.quote_id == MarketChoiceQuote.quote_id)
            .filter(Market.event_id.in_(event_ids), Market.is_live.is_(False),
                    MarketChoiceQuote.source == "oddspapi")
            .group_by(Market.event_id, Bookie.slug, MarketChoiceQuote.quote_id)
            .order_by(Market.event_id, Bookie.slug, MarketChoiceQuote.quote_id)
            .all()
        )
    refreshed = {(row[0], row[1]) for row in rows if row[9]}
    return [row for row in rows if not row[9] and (row[0], row[1]) in refreshed]


def write_untouched_report(rows, fixtures_by_event, run_started_at):
    path = REPORT_DIRECTORY / f"{run_started_at:%Y%m%dT%H%M%S}_untouched_quotes.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        for event_id, slug, quote_id, market_id, outcome_id, side, level, main_line, snapshots, _ in rows:
            handle.write(json.dumps({
                "event_id": event_id, "fixture_id": ",".join(fixtures_by_event.get(event_id, ())),
                "quote_id": quote_id, "bookmaker": slug, "source_market_id": market_id,
                "source_outcome_id": outcome_id, "exchange_side": side, "exchange_level": level,
                "main_line": main_line, "snapshots": snapshots,
            }) + "\n")
    return path


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--from", dest="from_date", type=date.fromisoformat, help="First kickoff day (local, YYYY-MM-DD)")
    parser.add_argument("--to", dest="to_date", type=date.fromisoformat, help="Last kickoff day (local, YYYY-MM-DD)")
    parser.add_argument("--event-id", dest="event_ids", type=int, action="append", default=[])
    parser.add_argument("--limit", type=int, help="Process at most N events")
    parser.add_argument("--commit", action="store_true", help="Request /historical-odds and replace stored odds")
    cache_source = parser.add_mutually_exclusive_group()
    cache_source.add_argument("--cache-from-debug", nargs="?", const=DEBUG_ODDS_DIRECTORY, type=Path, metavar="ROOT",
                              help="Rebuild the mainline cache from saved T-5 /odds responses "
                                   "(default debug/oddspapi/odds_responses)")
    cache_source.add_argument("--cache-from-file", type=Path, metavar="FILE",
                              help="Rebuild the mainline cache from a --save-cache file")
    parser.add_argument("--include-t1", action="store_true",
                        help="With --cache-from-debug, also use saved T-1 /odds responses (_t_1_odds_) "
                             "for events without a T-5 one")
    parser.add_argument("--save-cache", type=Path, metavar="FILE",
                        help="With --cache-from-debug, write the rebuilt cache to FILE for --cache-from-file")
    parser.add_argument("--save-debug-response", action="store_true",
                        help="Save each /historical-odds response under debug/oddspapi/odds_responses")
    args = parser.parse_args(argv)
    if args.save_cache and not args.cache_from_debug:
        parser.error("--save-cache requires --cache-from-debug")
    if args.include_t1 and not args.cache_from_debug:
        parser.error("--include-t1 requires --cache-from-debug")
    setup_logging()

    def select(require_cache=True):
        rows = select_cached_rows(from_date=args.from_date, to_date=args.to_date, event_ids=args.event_ids,
                                  limit=args.limit, require_cache=require_cache)
        return rows, [(key, sorted({row[4] for row in group if row[4]}))
                      for key, group in groupby(rows, key=lambda row: row[:4])]

    # Explicit events whose cache comes from debug responses or a cache file need none beforehand.
    rows, fixtures = select(require_cache=not (args.event_ids and (args.cache_from_debug or args.cache_from_file)))
    for (event_id, fixture_id, kickoff, _sport), books in fixtures:
        print(f"event={event_id} fixture={fixture_id} kickoff={kickoff.isoformat()} cached_bookmakers={','.join(books)}")
    print(f"{len(fixtures)} fixture(s) selected")
    caches = []
    if args.cache_from_debug:
        minutes = (*DEBUG_CAPTURE_MINUTES, T1_CAPTURE_MINUTES) if args.include_t1 else DEBUG_CAPTURE_MINUTES
        caches = caches_from_debug(fixtures, debug_odds_payloads(fixtures, args.cache_from_debug, minutes))
        print(f"{len(caches)} fixture(s) with a cache from a {'/'.join(f'T-{m}' for m in minutes)} debug /odds response; "
              f"{len(fixtures) - len(caches)} keep their current cache")
    elif args.cache_from_file:
        caches = caches_from_file(fixtures, args.cache_from_file)
        print(f"{len(caches)} fixture(s) with a cache in {args.cache_from_file}; "
              f"{len(fixtures) - len(caches)} keep their current cache")
    if args.save_cache:
        write_cache_file(caches, args.save_cache)
        print(f"Rebuilt cache of {len(caches)} fixture(s) written to {args.save_cache}")
    if not args.commit:
        if fixtures:
            print("Dry run: add --commit to request /historical-odds and replace stored odds")
        return 0
    if caches:
        print(f"{save_caches(caches)} mainline cache(s) rebuilt")
    rows, fixtures = select()
    if args.save_debug_response:
        # Debug mode saves every retained response only when the "save /odds
        # responses only" policy is off; this run requests /historical-odds.
        Config.ENABLE_ODDSPAPI_SAVE_ODDS_RESPONSES = False
    run_started_at = utc_now()
    recover_prematch_odds(rows, debug_mode=args.save_debug_response)
    fixtures_by_event = {}
    for (event_id, fixture_id, _kickoff, _sport), _books in fixtures:
        fixtures_by_event.setdefault(event_id, []).append(fixture_id)
    untouched = untouched_quotes(list(fixtures_by_event), run_started_at)
    if untouched:
        path = write_untouched_report(untouched, fixtures_by_event, run_started_at)
        print(f"{len(untouched)} quote(s) not returned by /historical-odds kept their old data: {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
