from datetime import date, timedelta
from types import SimpleNamespace

import pytest

from infrastructure.persistence.models import Competition, Event, EventDiscardMemory, EventSourceMapping
from infrastructure.persistence.repositories import EventRepository
from infrastructure.settings import discovery as settings
from modules.competition import competition_ids
from modules.events.discards.contracts import DeletionBatch
from modules.jobs.discovery.season_selection import select_seasons
from modules.jobs.tracked_discovery import run_tracked_discovery_job
from modules.sofascore.event_normalizer import normalize_event_payload
from modules.sofascore.results_parser import parse_event_result
from shared.temporal import utc_now
from tests.tracked_jobs_fixtures import POSTPONED, Provider, raw_event, track, use_database


@pytest.fixture
def database(tmp_path, monkeypatch):
    db = use_database(tmp_path, monkeypatch)
    yield db
    db.engine.dispose()


def stored_ids(db):
    with db.get_session() as session:
        return {row[0] for row in session.query(EventSourceMapping.source_event_id)}


def portugal(events, more=False):
    provider = Provider()
    provider.seasons(238, (97436, "26/27"), (77806, "25/26"))
    provider.page(238, 97436, "next", 0, events, more)
    return provider


@pytest.mark.parametrize("current_status, recovered", [(None, True), (POSTPONED, False)])
def test_rescheduled_event_returns_only_when_its_own_endpoint_confirms_it(
        database, monkeypatch, current_status, recovered):
    """Regression for 16450921: postponed, discarded, then played the next day."""
    track(monkeypatch, competition_ids.LIGA_PORTUGAL)
    stored = EventRepository.upsert_event(normalize_event_payload(raw_event(16450921, 0)))
    discard = DeletionBatch(origin="test")
    discard.record(stored.id, 16450921, parse_event_result({"event": raw_event(16450921, 0, status=POSTPONED)}))
    assert EventRepository.batch_delete_events(discard) == 1

    rescheduled = raw_event(16450921, 1)
    provider = portugal([rescheduled])
    provider.detail({**rescheduled, "status": current_status or rescheduled["status"]})
    summary = run_tracked_discovery_job(client=provider)

    assert stored_ids(database) == ({"16450921"} if recovered else set())
    assert (summary["discards_released"], summary["blocked_by_discard_memory"]) == ((1, 0) if recovered else (0, 1))
    assert summary["incomplete_tournaments"] == []
    with database.get_session() as session:
        assert session.query(EventDiscardMemory).count() == (0 if recovered else 1)


def test_phases_sharing_a_provider_season_are_read_once_and_keep_their_competition(database, monkeypatch):
    track(monkeypatch, competition_ids.ARGENTINA_APERTURA, competition_ids.ARGENTINA_CLAUSURA)
    provider = Provider()
    provider.seasons(155, (87913, "2026"))
    shared = dict(identity=competition_ids.ARGENTINA_APERTURA, season=87913)
    provider.page(155, 87913, "next", 0, [
        raw_event(1, 1, **shared), raw_event(2, 2, **shared, tournament_id=156467),
        raw_event(3, 3, **shared, tournament_id=169353),  # Playoffs are not tracked.
    ])
    summary = run_tracked_discovery_job(client=provider)
    assert provider.calls == ["/unique-tournament/155/seasons", "/unique-tournament/155/season/87913/events/next/0"]
    assert (summary["inserted"], summary["filtered_untracked_competition"]) == (2, 1)
    with database.get_session() as session:
        rows = session.query(EventSourceMapping.source_event_id, Competition.source_tournament_id).join(
            Event, Event.id == EventSourceMapping.event_id).join(
            Competition, Competition.competition_id == Event.competition_id).all()
    assert dict(map(tuple, rows)) == {"1": 143625, "2": 156467}


def test_seasons_join_every_latest_edition_published_and_stored(database):
    provider = Provider()
    provider.seasons(132, (106877, "2026"), (100772, "26/27"), (80229, "25/26"))
    assert select_seasons(provider, 132) == [100772, 106877]
    # The stored edition is still being played when the provider publishes the next one.
    EventRepository.upsert_event(normalize_event_payload(raw_event(1, 0, identity=competition_ids.MLS, season=86668)))
    provider.seasons(242, (99999, "2027"), (86668, "2026"), (70158, "2025"))
    assert select_seasons(provider, 242) == [86668, 99999]


def test_pages_are_limited_and_one_failure_does_not_stop_other_tournaments(database, monkeypatch):
    track(monkeypatch, competition_ids.LALIGA, competition_ids.LIGA_PORTUGAL)
    provider = portugal([raw_event(1, 1)], more=True)
    provider.page(238, 97436, "next", 1, [raw_event(2, 2)], more=True)
    provider.bodies["/unique-tournament/8/seasons"] = RuntimeError("provider unavailable")

    assert settings.TRACKED_DISCOVERY.pages == 1
    assert run_tracked_discovery_job(client=provider)["incomplete_tournaments"] == [8]
    assert stored_ids(database) == {"1"}
    # Page 2 does not exist: a 404 ends the feed and is not a failure.
    assert run_tracked_discovery_job(pages=3, client=provider)["incomplete_tournaments"] == [8]
    assert stored_ids(database) == {"1", "2"}


def test_an_existing_upcoming_event_gets_its_season_and_new_kickoff(database, monkeypatch):
    track(monkeypatch, competition_ids.LIGA_PORTUGAL)
    sparse = normalize_event_payload(raw_event(1, 1))
    sparse["event"].update(season_id=None, season_name=None)
    EventRepository.upsert_event(sparse)
    summary = run_tracked_discovery_job(client=portugal([raw_event(1, 3)]))
    assert (summary["inserted"], summary["updated"]) == (0, 1)
    with database.get_session() as session:
        event = session.query(Event).one()
        assert event.season_id == 97436 and event.starts_at > utc_now() + timedelta(days=2)


MORNING = dict(after_daily_passes=frozenset({"actualizacion"}))


@pytest.mark.parametrize("configured, finished, queued", [
    ({}, [("anticipada", 17), ("actualizacion", 18)], 2),
    (MORNING, [("anticipada", 17), ("actualizacion", 18)], 1),
    ({**MORNING, "interval_days": 2}, [("actualizacion", day) for day in (17, 18, 19, 20)], 2),
    ({}, [], 0),
    (dict(enabled=False), [("anticipada", 17)], 0),
])
def test_daily_passes_queue_discovery_as_a_separate_job(monkeypatch, configured, finished, queued):
    import modules.jobs.daily_discovery as daily
    from app.runtime import ApplicationRuntime

    monkeypatch.setattr(settings, "TRACKED_DISCOVERY", settings.TrackedDiscoverySettings(**configured))
    monkeypatch.setattr(daily, "run_daily_discovery_job",
                        lambda on_pass_finished: [on_pass_finished(name, date(2026, 12, day)) for name, day in finished])
    requests, action = [], object()
    runtime = ApplicationRuntime.__new__(ApplicationRuntime)
    runtime.scheduler = SimpleNamespace(dispatch=requests.append)
    runtime.fixtures = SimpleNamespace(retry_due=lambda: None)
    runtime.jobs = {"tracked_discovery": action}
    runtime._run_daily_discovery()
    assert [(request.key, request.action) for request in requests] == [("tracked_discovery", action)] * queued


@pytest.mark.parametrize("build", [
    lambda: settings.TrackedDiscoverySettings(pages=0),
    lambda: settings.TrackedDiscoverySettings(after_daily_passes=frozenset({"noche"})),
    lambda: settings.TrackedRecoverySettings(interval_days=0),
    lambda: settings.TrackedDiscoverySettings(interval_days=0),
])
def test_invalid_settings_fail_at_startup(build):
    with pytest.raises(ValueError):
        build()
