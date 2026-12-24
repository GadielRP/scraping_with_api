"""
Sport Seasons Processing - Generic event extractor for any sport/competition

Usage:
    python sport_seasons_processing.py <season_id> --tournament <tournament_id>
    
Example:
    python sport_seasons_processing.py 65360 --tournament 132  # NBA 2024/2025
    python sport_seasons_processing.py 58766 --tournament 17   # Premier League 2024/2025
    
The script uses the SofaScore client to fetch all events for a unique
tournament/season and:
1. Upserts canonical Event rows plus Participant/Competition FKs
2. Writes the SofaScore source mapping (source_event_id, tournament, season)
3. Saves all available betting markets (MarketOddsIngestionService), unless --skip-odds
4. Extracts and saves results for finished events
5. With --with-discipline, collects disciplinary incidents after result commits

Event.id is the internal canonical ID. SofaScore's event ID lives on
event_source_mappings.source_event_id for source='sofascore'.
"""

from modules.sofascore import api_client
from modules.standings.group_sync import sync_pending_groups
from modules.sofascore.event_identity import resolve_sofascore_event_identity
from modules.sofascore.odds_fetcher import SofaScoreOddsFetcher
from infrastructure.persistence.repositories import (
    EventRepository,
    EventSourceMappingRepository,
    MarketRepository,
    ResultRepository,
)
from modules.odds_ingestion.market_odds_ingestion_service import (
    MarketOddsIngestionService,
)
from infrastructure.persistence.models import Event, Result
from infrastructure.persistence.schema_version import verify_schema_at_head
from infrastructure.persistence.database import db_manager
from shared.temporal import utc_now
from sqlalchemy import or_
from typing import Dict, List, Tuple
import logging
from modules.events.discards.contracts import DeletionBatch
from modules.sofascore.results_parser import parse_event_result
import argparse
import time
from infrastructure.settings.discipline import DisciplineSettings
from infrastructure.settings.job_execution import JobExecutionSettings
from modules.jobs.discipline_collection_job.post_results import build_post_results_collector
from modules.jobs.results_collection_job.contracts import CommittedResultEvent
from modules.discipline.contracts import Outcome

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

season_to_process = [
    # basketball regular leagues
    {"season_name": "WNBA 2026", "tournament_id": 486, "season_id": 89004},
    {"season_name": "NBA 26/27", "tournament_id": 132, "season_id": 100772},
    {"season_name": "NBA 25/26", "tournament_id": 132, "season_id": 80229},
    {"season_name": "NBA 24/25", "tournament_id": 132, "season_id": 65360},
    {"season_name": "NBA 23/24", "tournament_id": 132, "season_id": 54105},
    {"season_name": "NBA 22/23", "tournament_id": 132, "season_id": 45096},
    {"season_name": "NBA 21/22", "tournament_id": 132, "season_id": 38191},
    {"season_name": "NBA 20/21", "tournament_id": 132, "season_id": 34951},

    # football reguar leagues
    {"season_name": "Laliga 2026", "tournament_id": 8, "season_id": 97268},
    {"season_name": "Laliga 2025", "tournament_id": 8, "season_id": 77559},
    {"season_name": "Laliga 2024", "tournament_id": 8, "season_id": 61643},
    {"season_name": "Laliga 2023", "tournament_id": 8, "season_id": 52376},
    {"season_name": "Laliga 2022", "tournament_id": 8, "season_id": 42409},
    {"season_name": "Laliga 2021", "tournament_id": 8, "season_id": 37223},
    {"season_name": "Laliga 2020", "tournament_id": 8, "season_id": 32501},
    {"season_name": "Premier League 2026", "tournament_id": 17, "season_id": 96668},
    {"season_name": "Premier League 2025", "tournament_id": 17, "season_id": 76986},
    {"season_name": "Premier League 2024", "tournament_id": 17, "season_id": 61627},
    {"season_name": "Premier League 2023", "tournament_id": 17, "season_id": 52186},
    {"season_name": "Premier League 2022", "tournament_id": 17, "season_id": 41886},
    {"season_name": "Premier League 2021", "tournament_id": 17, "season_id": 37036},
    {"season_name": "Premier League 2020", "tournament_id": 17, "season_id": 29415},
    {"season_name": "MLS 2026", "tournament_id": 242, "season_id": 86668},
    {"season_name": "NFL 2026", "tournament_id": 9464, "season_id": 94366},
    {"season_name": "NFL 2025", "tournament_id": 9464, "season_id": 75522},
    {"season_name": "NFL 2024", "tournament_id": 9464, "season_id": 60592},
    {"season_name": "NFL 2023", "tournament_id": 9464, "season_id": 51361},
    {"season_name": "NFL 2022", "tournament_id": 9464, "season_id": 46786},
    {"season_name": "NFL 2021", "tournament_id": 9464, "season_id": 36422},
    {"season_name": "NFL 2020", "tournament_id": 9464, "season_id": 27719},
    {"season_name": "MLB 2026", "tournament_id": 11205, "season_id": 84695},
    {"season_name": "MLB 2025", "tournament_id": 11205, "season_id": 68611},
    {"season_name": "MLB 2024", "tournament_id": 11205, "season_id": 57577},
    {"season_name": "NHL 2026", "tournament_id": 234, "season_id": 98450},
    {"season_name": "NHL 2025", "tournament_id": 234, "season_id": 78476},
    {"season_name": "Liiga 2026", "tournament_id":134, "season_id": 96425},
    {"season_name": "Serie A 2026", "tournament_id": 23, "season_id": 95836},
    {"season_name": "Serie A 2025", "tournament_id": 23, "season_id": 76457},
    {"season_name": "Bundesliga 2026", "tournament_id": 35, "season_id": 97464},
    {"season_name": "Bundesliga 2025", "tournament_id": 35, "season_id": 77333},
    {"season_name": "Liga Portugal 2025", "tournament_id": 238, "season_id": 77806},
    {"season_name": "Liga Portugal 2026", "tournament_id": 238, "season_id": 97436},
    {"season_name": "League 1 2026", "tournament_id": 34, "season_id": 96127},
    {"season_name": "League 1 2025", "tournament_id": 34, "season_id": 77356},
    {"season_name": "Saudi Pro League 2026", "tournament_id": 955, "season_id": 99275},
    {"season_name": "Saudi Pro League 2025", "tournament_id": 955, "season_id": 80443},
    {"season_name": "SHL 2025", "tournament_id": 261, "season_id": 75679},
    {"season_name": "CBA 2025", "tournament_id": 1566, "season_id": 85375},
    {"season_name": "LPF Argentina 2026", "tournament_id": 155, "season_id": 87913},
    {"season_name": "LPF Argentina Clausura 2025", "tournament_id": 155, "season_id": 77826},
    {"season_name": "LPF Argentina Apertura 2025", "tournament_id": 155, "season_id": 70268},
    {"season_name": "LPF Argentina 2024", "tournament_id": 155, "season_id": 57478},
    {"season_name": "LPF Argentina 2023", "tournament_id": 155, "season_id": 47647},
    {"season_name": "Brasileirão Betano 2026", "tournament_id": 325, "season_id": 87678},
    {"season_name": "Eridivisie 2026", "tournament_id": 37, "season_id": 96143},
    {"season_name": "Liga MX Apertura 2026", "tournament_id": 11621, "season_id": 96191},
    {"season_name": "Liga MX Apertura 2025", "tournament_id": 11621, "season_id": 76500},
    {"season_name": "Liga MX Clausura 2025", "tournament_id": 11620, "season_id": 87699},

    # trophy/cup seasons (not leagues) - these are often used for international competitions
    {"season_name": "FA Cup 2026", "tournament_id": 19, "season_id": 102079},
    {"season_name": "FA Cup 2025", "tournament_id": 19, "season_id": 82557},
    {"season_name": "Copa del Rey 2025", "tournament_id": 329, "season_id": 82988},
    {"season_name": "Coppa Italia 2025", "tournament_id": 328, "season_id": 77308},
    {"season_name": "Copa Argentina 2025", "tournament_id": 102, "season_id": 70664},
    {"season_name": "Copa Argentina 2026", "tournament_id": 102, "season_id": 88177},
    {"season_name": "taça de Portugal 2025", "tournament_id": 336, "season_id": 80287},
    {"season_name": "Copa do Brasil 2025", "tournament_id": 373, "season_id": 71944},
    {"season_name": "KNVB Beker 2025", "tournament_id": 330, "season_id": 81932},
    {"season_name": "US Open Cup 2026", "tournament_id": 495, "season_id": 90046},
    {"season_name": "US Open Cup 2025", "tournament_id": 495, "season_id": 71737},
    {"season_name": "Copa Argentina 2026", "tournament_id": 1024, "season_id": 88177},

    # international competitions
    {"season_name": "UEFA Champions League 2026", "tournament_id": 7, "season_id": 96518},
    {"season_name": "UEFA Champions League 2025", "tournament_id": 7, "season_id": 76953},
    {"season_name": "CONMEBOL Libertadores 2026", "tournament_id": 384, "season_id": 87760},
    {"season_name": "CONMEBOL Libertadores 2025", "tournament_id": 384, "season_id": 70083},
    {"season_name": "CONMEBOL Sudamericana 2026", "tournament_id": 480, "season_id": 87770},
    {"season_name": "CONMEBOL Sudamericana 2025", "tournament_id": 480, "season_id": 70070}
    
]


def initialize_database():
    """Require a reachable database at the deployed Alembic revision."""
    logger.info("Checking database schema...")
    
    try:
        if not db_manager.test_connection():
            logger.error("❌ Database connection failed - cannot proceed")
            return False
        
        logger.info("Verifying the Alembic schema...")
        if not verify_schema_at_head(db_manager.engine):
            logger.error("Alembic schema verification failed")
            return False
        
        logger.info("Database schema is ready")
        return True
        
    except Exception as e:
        logger.error(f"❌ Failed to initialize database: {e}")
        import traceback
        logger.error(traceback.format_exc())
        return False

def deduplicate_event_payloads(events: List[Dict]) -> tuple[List[Dict], list[int]]:
    by_id: Dict[int, Dict] = {}
    duplicate_ids: list[int] = []

    for event_data in events:
        event_payload = event_data.get("event", event_data) if event_data else {}
        event_id = event_payload.get("id")
        if not event_id:
            continue

        if event_id in by_id:
            duplicate_ids.append(event_id)

        by_id[event_id] = event_data

    return list(by_id.values()), duplicate_ids


def describe_event_status(raw_event: Dict) -> str:
    status = raw_event.get("status") or {}
    code = status.get("code")
    status_type = status.get("type")
    description = status.get("description")
    return f"code={code}, type={status_type}, description={description}"


def get_existing_season_event_ids_from_db(season_ids: tuple[int, ...]) -> set[int]:
    if not season_ids:
        return set()

    with db_manager.get_session() as session:
        rows = session.query(Event.id).filter(Event.season_id.in_(season_ids)).all()
        return {row[0] for row in rows if row[0]}


def get_season_events_missing_from_view(
    season_ids: tuple[int, ...],
    cutoff_time=None,
) -> list[int]:
    if not season_ids:
        return []

    with db_manager.get_session() as session:
        query = (
            session.query(Event.id)
            .outerjoin(Result, Result.event_id == Event.id)
            .filter(Event.season_id.in_(season_ids))
            .filter(
                or_(
                    Result.event_id.is_(None),
                    Result.home_score.is_(None),
                    Result.away_score.is_(None),
                    Event.home_participant_id.is_(None),
                    Event.away_participant_id.is_(None),
                    Event.competition_id.is_(None),
                )
            )
        )

        if cutoff_time is not None:
            query = query.filter(Event.starts_at <= cutoff_time)

        rows = query.order_by(Event.starts_at).all()
        return [row[0] for row in rows if row[0]]


def _flush_results(results, references, collect_discipline):
    """Commit one bounded batch, then hand off only confirmed scalar references."""
    if not results:
        return 0
    confirmed = ResultRepository.batch_upsert_results(results)
    committed = tuple(ref for ref in references if ref.event_id in confirmed)
    results.clear()
    references.clear()
    if collect_discipline is not None and committed:
        collect_discipline(committed)
    return len(confirmed)


def reconcile_existing_season_events(
    season_ids: tuple[int, ...],
    fetched_canonical_event_ids: set[int],
    canceled_event_ids_to_delete: DeletionBatch,
    cutoff_time=None,
    collect_discipline=None,
) -> dict:
    if cutoff_time is None:
        cutoff_time = utc_now()

    candidate_ids = get_season_events_missing_from_view(
        season_ids=season_ids,
        cutoff_time=cutoff_time,
    )
    existing_season_event_ids = get_existing_season_event_ids_from_db(season_ids)
    candidate_ids = [event_id for event_id in candidate_ids if event_id in existing_season_event_ids]

    logger.info(
        "Reconciliation scope: season_ids=%s | cutoff_time=%s | candidates=%s",
        season_ids,
        cutoff_time,
        len(candidate_ids),
    )

    reconciled_metadata = 0
    results_to_upsert: List[Tuple[int, Dict]] = []
    still_pending = 0
    failed_direct_fetch_count = 0
    references = []
    results_inserted_or_updated = 0
    batch_size = JobExecutionSettings().event_write_batch_size

    for event_id in candidate_ids:
        if len(results_to_upsert) >= batch_size:
            results_inserted_or_updated += _flush_results(results_to_upsert, references, collect_discipline)
        try:
            if event_id not in fetched_canonical_event_ids:
                logger.info("Reconciling season event %s not returned by current season endpoint", event_id)

            sofascore_event_id = resolve_sofascore_event_identity(event_id).sofascore_event_id
            response = api_client.request_json_or_none(f"/event/{sofascore_event_id}")
            if not response or "event" not in response:
                failed_direct_fetch_count += 1
                logger.warning("Could not fetch direct event response for reconciliation event %s", event_id)
                continue

            raw_event = response["event"]
            event_data = api_client.normalize_event_payload(raw_event, discovery_source="scraping_on_command")
            event_payload = dict(event_data.get("event", event_data))
            event_payload.pop("discovery_source", None)
            event_data["event"] = event_payload
            saved_event = EventRepository.upsert_event(event_data)
            if saved_event:
                reconciled_metadata += 1

            parsed = parse_event_result({"event": raw_event})
            result_data = parsed.result if parsed.kind == "finished" else None

            if parsed.kind in {"canceled", "finished_empty_score"}:
                canceled_event_ids_to_delete.record(event_id, raw_event["id"], parsed)
                logger.info(
                    "Queued canceled/postponed reconciliation event %s for batch deletion. status=%s",
                    event_id,
                    describe_event_status(raw_event),
                )
                continue

            if result_data:
                results_to_upsert.append((event_id, result_data))
                if collect_discipline is not None and saved_event is not None:
                    references.append(CommittedResultEvent(saved_event.id, saved_event.sport, saved_event.competition_id))
            else:
                still_pending += 1
                logger.info(
                    "Reconciliation event %s has no finished result yet. status=%s",
                    event_id,
                    describe_event_status(raw_event),
                )
        except Exception as exc:
            failed_direct_fetch_count += 1
            logger.error("Error reconciling event %s: %s", event_id, exc)

    results_inserted_or_updated += _flush_results(results_to_upsert, references, collect_discipline)
    logger.info("Committed reconciliation results=%s", results_inserted_or_updated)

    return {
        "reconciled_metadata": reconciled_metadata,
        "results_inserted_or_updated": results_inserted_or_updated,
        "queued_for_deletion": len(canceled_event_ids_to_delete),
        "still_pending": still_pending,
        "failed_direct_fetch_count": failed_direct_fetch_count,
    }


def fetch_season_events(tournament_id: int, season_id: int) -> List[Dict]:
    """
    Fetch all events for a given season by incrementing fetch_number until 404.
    Works for any sport/competition.
    
    Args:
        tournament_id: The SofaScore unique tournament ID (e.g., 132 for NBA, 17 for Premier League)
        season_id: The SofaScore season ID
    
    Returns:
        List of event dictionaries extracted from the API responses
    """
    all_events = []
    fetch_number = 0
    
    logger.info(f"Starting to fetch events for tournament {tournament_id}, season {season_id}")
    
    #set to True for full season, set currently to 5 for latest 5 batches per season.
    while True:
        endpoint = f"/unique-tournament/{tournament_id}/season/{season_id}/events/last/{fetch_number}"
        
        
        # Use the safe request facade so 404s still end the fetch loop cleanly.
        response = api_client.request_json_or_none(endpoint)
        
        if not response:
            logger.info(f"No more events found (received 404 or error). Total batches fetched: {fetch_number}")
            break
        
        # Extract events from response
        if 'events' in response:
            batch_events = response['events']
            logger.info(f"Batch {fetch_number}: Found {len(batch_events)} events")
            
            # Process each event through get_event_information
            for event in batch_events:
                try:
                    event_data = api_client.normalize_event_payload(event, discovery_source='scraping_on_command')
                    event_payload = event_data.get('event', event_data)
                    
                    # Validate required fields
                    required_fields = ['id', 'slug', 'startTimestamp', 'sport', 'competition', 'homeTeam', 'awayTeam']
                    if all(event_payload.get(field) for field in required_fields):
                        # Store the raw event for later result extraction (avoids redundant API calls)
                        event_data['_raw_event'] = event
                        all_events.append(event_data)
                    else:
                        logger.warning(f"Event {event.get('id')} missing required fields, skipping")
                        
                except Exception as e:
                    logger.error(f"Error processing event in batch {fetch_number}: {e}")
                    continue
        else:
            logger.warning(f"Batch {fetch_number}: No 'events' key in response")
        
        fetch_number += 1
    
    logger.info(f"Fetching complete. Total events extracted: {len(all_events)}")
    return all_events

def process_season(tournament_id: int, season_id: int, fetch_odds: bool = True, *, with_discipline: bool = False):
    """
    Fetch and process all events for a given season.
    Works for any sport/competition.
    
    Uses the new market-based odds flow (MarketRepository) to save ALL available
    betting markets, not just 1X2 odds, unless fetch_odds is False.
    
    Args:
        tournament_id: The SofaScore unique tournament ID
        season_id: The SofaScore season ID
        fetch_odds: When False, skip SofaScore odds fetch/ingestion
        with_discipline: Collect comments through the shared discipline runner
    """
    if with_discipline and not DisciplineSettings().full_feed_verified:
        raise ValueError("--with-discipline requires DisciplineSettings.full_feed_verified=True")
    comments_fetched_count = 0
    incident_inserted_event_ids: set[int] = set()

    def record_discipline_event(event, report):
        nonlocal comments_fetched_count
        acquisition = report.acquisition
        if acquisition is not None:
            comments_fetched_count += acquisition.comments_count
        if (report.outcome == Outcome.UPDATED and acquisition is not None
                and acquisition.incidents):
            incident_inserted_event_ids.add(event.event_id)

    collect_discipline = (build_post_results_collector(
                              origin="season",
                              enabled=True,
                              on_event=record_discipline_event,
                          )
                          if with_discipline else None)
    logger.info("=" * 80)
    logger.info(f"Processing Season: Tournament {tournament_id}, Season {season_id}")
    logger.info("fetch_odds: %s", fetch_odds)
    logger.info("=" * 80)

    # In this script, tournament_id is the SofaScore uniqueTournament.id used by /unique-tournament/{id}/...
    processing_season_ids = (int(season_id),)
    events = fetch_season_events(tournament_id, season_id)

    if not events:
        logger.warning(f"No events found for tournament {tournament_id}, season {season_id}")
        return

    raw_count = len(events)
    events, duplicate_ids = deduplicate_event_payloads(events)
    logger.info(
        "Fetched season entries: %s | unique events: %s | duplicate entries removed: %s",
        raw_count,
        len(events),
        len(duplicate_ids),
    )
    if duplicate_ids:
        logger.warning("Duplicate event IDs returned by season endpoint: %s", sorted(set(duplicate_ids)))

    # Step 2: Sort events by startTimestamp (oldest to newest)
    events.sort(key=lambda x: x.get('event', x)['startTimestamp'])
    logger.info("Events sorted by start timestamp (oldest to newest)")

    fetched_canonical_event_ids: set[int] = set()

    # Step 3: Process events individually and fetch odds for each
    logger.info(f"Starting to process {len(events)} events with discovery_source='scraping_on_command'")

    processed_count = 0
    inserted_count = 0
    updated_count = 0
    skipped_count = 0
    markets_processed_count = 0
    markets_skipped_count = 0
    results_to_upsert: List[Tuple[int, Dict]] = []
    canceled_event_ids_to_delete = DeletionBatch(origin="sport_seasons_processing")
    missing_odds_event_ids = set()
    odds_fetcher = SofaScoreOddsFetcher(api_client) if fetch_odds else None
    references = []
    results_processed_count = 0
    batch_size = JobExecutionSettings().event_write_batch_size

    for event_data in events:
        if len(results_to_upsert) >= batch_size:
            results_processed_count += _flush_results(results_to_upsert, references, collect_discipline)
        try:
            # Upsert event
            write_result = EventRepository.batch_upsert_events([event_data], "sofascore", "direct", 1.0)
            event = next(iter(write_result.events.values()), None)

            if event:
                processed_count += 1
                inserted_count += write_result.inserted
                updated_count += write_result.updated
                event_payload = event_data.get('event', event_data)
                sofascore_event_id = event_payload['id']
                event_id = event.id
                fetched_canonical_event_ids.add(event_id)
                logger.debug(
                    f"Event sofascore_event_id={sofascore_event_id} upserted as canonical_event_id={event_id}: {event_payload.get('homeTeam')} vs {event_payload.get('awayTeam')}"
                )

                if not fetch_odds:
                    logger.debug("Skipping odds fetch for event %s (--skip-odds)", event_id)
                else:
                    # Check if event already has markets stored before fetching odds
                    existing_market_count = MarketRepository.get_market_count(event_id)

                    if existing_market_count > 0:
                        # Event already has markets stored, skip odds fetching
                        markets_skipped_count += 1
                        logger.debug(f"Event {event_id} already has {existing_market_count} markets stored, skipping odds fetch")
                    else:
                        # Fetch and save ALL markets using MarketRepository (new flow)
                        try:
                            fetch_result = odds_fetcher.fetch_odds(
                                sofascore_event_id,
                                event_payload.get('slug'),
                            )
                            if fetch_result.endpoint_missing:
                                missing_odds_event_ids.add(event_id)
                                logger.info(
                                    "🚫 SofaScore odds endpoint missing for event %s",
                                    event_id,
                                )
                                final_odds_response = None
                            else:
                                final_odds_response = fetch_result.payload

                            if final_odds_response:
                                ingestion_result = (
                                    MarketOddsIngestionService.save_from_sofascore_response(
                                        event_id,
                                        final_odds_response,
                                    )
                                )
                                if ingestion_result.markets_saved > 0:
                                    markets_processed_count += 1
                                    logger.debug(
                                        "Saved %s markets for event %s",
                                        ingestion_result.markets_saved,
                                        event_id,
                                    )
                                else:
                                    logger.debug(
                                        "No markets saved for event %s: %s",
                                        event_id,
                                        ingestion_result.reason,
                                    )
                            else:
                                logger.debug(f"No odds response for event {event_id}")
                        except Exception as e:
                            logger.error(f"Error processing markets for event {event_id}: {e}")

                # Extract and queue results for this event (using already-fetched data)
                try:
                    raw_event = event_data.get('_raw_event')
                    if raw_event:
                        parsed = parse_event_result({'event': raw_event})
                        result_data = parsed.result if parsed.kind == 'finished' else None

                        if parsed.kind in {'canceled', 'finished_empty_score'}:
                            canceled_event_ids_to_delete.record(event_id, raw_event["id"], parsed)
                            logger.info(
                                "Queued canceled/postponed event %s for batch deletion. status=%s",
                                event_id,
                                describe_event_status(raw_event),
                            )
                            continue

                        if result_data:
                            results_to_upsert.append((event_id, result_data))
                            if collect_discipline is not None:
                                references.append(CommittedResultEvent(event.id, event.sport, event.competition_id))
                            logger.debug(
                                "Queued results for event %s: %s-%s",
                                event_id,
                                result_data.get('home_score'),
                                result_data.get('away_score'),
                            )
                        else:
                            logger.debug(f"No results data for event {event_id} (may not be finished)")
                    else:
                        logger.warning(f"No raw event data for event {event_id}")
                except Exception as e:
                    logger.error(f"Error processing results for event {event_id}: {e}")
            else:
                skipped_count += 1
                event_payload = event_data.get('event', event_data)
                logger.warning(f"Failed to upsert event {event_payload.get('id')}")

        except Exception as e:
            skipped_count += 1
            event_payload = event_data.get('event', event_data)
            logger.error(f"Error processing event {event_payload.get('id')}: {e}")
            continue

    results_processed_count += _flush_results(results_to_upsert, references, collect_discipline)
    logger.info("Committed season results=%s", results_processed_count)

    reconciliation_cutoff_time = utc_now()
    if fetch_odds:
        EventSourceMappingRepository.mark_odds_unavailable(
            missing_odds_event_ids,
            "sofascore",
        )
    reconciliation_stats = reconcile_existing_season_events(
        season_ids=processing_season_ids,
        fetched_canonical_event_ids=fetched_canonical_event_ids,
        canceled_event_ids_to_delete=canceled_event_ids_to_delete,
        cutoff_time=reconciliation_cutoff_time,
        collect_discipline=collect_discipline,
    )

    canceled_events_deleted = 0
    if canceled_event_ids_to_delete:
        canceled_events_deleted = EventRepository.batch_delete_events(canceled_event_ids_to_delete)
        logger.info(
            "Deleted %s canceled events in batch: %s",
            canceled_events_deleted,
            sorted(canceled_event_ids_to_delete),
        )

    sync_pending_groups(api_client, tournament_id, season_id)
    logger.info("=" * 80)
    logger.info(f"Season Processing Complete! (Tournament: {tournament_id}, Season: {season_id})")
    logger.info("requested_season_id: %s", season_id)
    logger.info("processing_season_ids: %s", processing_season_ids)
    logger.info("reconciliation_cutoff_time: %s", reconciliation_cutoff_time)
    logger.info("fetched_entries_raw: %s", raw_count)
    logger.info("fetched_unique_events: %s", len(events))
    logger.info("duplicate_entries_removed: %s", len(duplicate_ids))
    logger.info("processed_count: %s", processed_count)
    logger.info("inserted_count: %s", inserted_count)
    logger.info("updated_count: %s", updated_count)
    logger.info("skipped_count: %s", skipped_count)
    logger.info("fetch_odds: %s", fetch_odds)
    logger.info("markets_processed_count: %s", markets_processed_count)
    logger.info("markets_skipped_count: %s", markets_skipped_count)
    logger.info("results_processed_count: %s", results_processed_count)
    logger.info("reconciliation_metadata_updated: %s", reconciliation_stats["reconciled_metadata"])
    logger.info("reconciliation_results_upserted: %s", reconciliation_stats["results_inserted_or_updated"])
    logger.info("reconciliation_pending_not_finished: %s", reconciliation_stats["still_pending"])
    logger.info("canceled_events_queued: %s", len(canceled_event_ids_to_delete))
    logger.info("canceled_events_deleted: %s", canceled_events_deleted)
    logger.info("failed_direct_fetch_count: %s", reconciliation_stats["failed_direct_fetch_count"])
    if with_discipline:
        logger.info("discipline_comments_fetched: %s", comments_fetched_count)
        logger.info(
            "discipline_events_with_incident_insertions: %s",
            len(incident_inserted_event_ids),
        )
    logger.info("=" * 80)

def main():
    """
    Main CLI interface for season processing.
    
    Usage:
        python sport_seasons_processing.py <season_id> --tournament <tournament_id>
        
    Examples:
        python sport_seasons_processing.py 65360 -t 132      # NBA 2024/2025
        python sport_seasons_processing.py 58766 -t 17       # Premier League 2024/2025
        python sport_seasons_processing.py 61644 -t 8        # La Liga 2024/2025
    
    Common tournament IDs:
        NBA: 132
        Premier League: 17
        La Liga: 8
        Serie A: 23
        Bundesliga: 35
        Ligue 1: 34
        Champions League: 7
        Euroleague: 138
    """
    parser = argparse.ArgumentParser(
        description='Extract and process season events from SofaScore API (any sport)',
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python sport_seasons_processing.py 65360 -t 132    # NBA 2024/2025
  python sport_seasons_processing.py 58766 -t 17     # Premier League 2024/2025
  
Common tournament IDs:
  NBA: 132 | Premier League: 17 | La Liga: 8 | Serie A: 23
  Bundesliga: 35 | Ligue 1: 34 | Champions League: 7 | Euroleague: 138
        """
    )
    parser.add_argument(
        'season_id',
        type=int,
        nargs='?',
        help='SofaScore season ID to process'
    )
    parser.add_argument(
        '-t', '--tournament',
        type=int,
        required=False,
        help='SofaScore unique tournament ID (e.g., 132 for NBA, 17 for Premier League)'
    )
    parser.add_argument(
        '--auto',
        action='store_true',
        help='Automatically process all seasons defined in season_to_process list'
    )
    parser.add_argument(
        '--season_name',
        type=str,
        help='Process a specific season by name from the season_to_process list'
    )
    parser.add_argument(
        '--skip-odds',
        action='store_true',
        help='Skip SofaScore odds fetch and market ingestion (events and results only)'
    )
    parser.add_argument(
        '--with-discipline',
        action='store_true',
        help='Collect disciplinary incidents from comments after result commits; respects discipline settings'
    )
    parser.add_argument(
        '--skip-db-init',
        action='store_true',
        help='Skip database initialization (use only if schema is up to date)'
    )
    
    args = parser.parse_args()
    
    # Initialize database schema first (unless skipped)
    if not args.skip_db_init:
        if not initialize_database():
            logger.error("Database initialization failed. Use --skip-db-init to bypass.")
            return
    else:
        logger.warning("⚠️ Skipping database initialization - ensure schema is up to date!")
    
    # Logic for different execution modes
    if args.auto:
        logger.info(f"Starting auto-processing for {len(season_to_process)} seasons...")
        for i, season in enumerate(season_to_process):
            t_id = season['tournament_id']
            s_id = season['season_id']
            s_name = season['season_name']
            
            logger.info(f"[{i+1}/{len(season_to_process)}] Auto-processing: {s_name} (ID: {s_id}, Tournament: {t_id})")
            process_season(t_id, s_id, fetch_odds=not args.skip_odds, with_discipline=args.with_discipline)
            
            if i < len(season_to_process) - 1:
                logger.info("Waiting 60 seconds before next season to avoid detection...")
                time.sleep(60)
        
        logger.info("✅ Auto-processing complete!")

    elif args.season_name:
        # Find matching season
        matched_season = next((s for s in season_to_process if s['season_name'].lower() == args.season_name.lower()), None)
        
        if matched_season:
            logger.info(f"Found match for season name: {matched_season['season_name']}")
            process_season(
                matched_season['tournament_id'],
                matched_season['season_id'],
                fetch_odds=not args.skip_odds,
                with_discipline=args.with_discipline,
            )
        else:
            logger.error(f"❌ No season found with name: '{args.season_name}' in season_to_process list.")
            logger.info("Available seasons:")
            for s in season_to_process:
                logger.info(f" - {s['season_name']}")
    
    elif args.season_id and args.tournament:
        # Process the single season provided via CLI
        process_season(args.tournament, args.season_id, fetch_odds=not args.skip_odds, with_discipline=args.with_discipline)
    
    else:
        logger.error("❌ Missing arguments. Provide EITHER (--auto) OR (--season_name NAME) OR (season_id -t tournament_id)")
        parser.print_help()


if __name__ == "__main__":
    main()
