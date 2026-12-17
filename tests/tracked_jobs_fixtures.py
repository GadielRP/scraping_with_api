"""Isolated database and provider shared by the tracked discovery and recovery tests."""

import json

from infrastructure.persistence.database import DatabaseManager
from infrastructure.persistence.orm_base import Base
from infrastructure.persistence.repositories import (
    event_repository, event_source_mapping_repository, result_repository, season_repository,
)
from infrastructure.settings import Config
from modules.competition import competition_ids
from modules.jobs.discovery import tracked_tournaments
from modules.sofascore.client import SofaScoreAPI
from modules.sofascore.event_normalizer import normalize_event_payload
from modules.sofascore.exceptions import SofaScoreNotFoundException
from shared.temporal import utc_now

DAY = 86400
POSTPONED = dict(code=60, type="postponed", description="Postponed")
NOT_STARTED = dict(code=0, type="notstarted", description="Not started")
FINISHED = dict(code=100, type="finished", description="Ended")


def use_database(tmp_path, monkeypatch):
    db = DatabaseManager(f'sqlite:///{tmp_path / "tracked.db"}')
    Base.metadata.create_all(db.engine)
    for module in (event_repository, event_source_mapping_repository, result_repository, season_repository):
        monkeypatch.setattr(module, "db_manager", db)
    monkeypatch.setattr(Config, "SUPPORTED_SPORTS", ["Football", "Basketball"])
    monkeypatch.setattr(Config, "EVENT_WRITE_BATCH_SIZE", 100)
    monkeypatch.setattr(Config, "EVENT_DISCARD_MEMORY_ENABLED", True)
    monkeypatch.setattr(Config, "EVENT_DISCARD_MEMORY_KINDS", ["canceled", "finished_empty_score", "not_found"])
    return db


def track(monkeypatch, *identities):
    monkeypatch.setattr(tracked_tournaments, "TRACKED_COMPETITION_IDENTITIES", frozenset(identities))


def raw_event(number, days, *, identity=competition_ids.LIGA_PORTUGAL, season=97436, status=NOT_STARTED,
              tournament_id=None, score=None):
    home, away = score or (None, None)
    return dict(
        id=number, slug=f"match-{number}", startTimestamp=int(utc_now().timestamp()) + days * DAY, status=status,
        season=dict(id=season, name="Season 26/27", year="26/27"),
        homeTeam=dict(id=number * 10 + 1, name="Home"), awayTeam=dict(id=number * 10 + 2, name="Away"),
        homeScore={} if home is None else dict(current=home, display=home, normaltime=home),
        awayScore={} if away is None else dict(current=away, display=away, normaltime=away),
        tournament=dict(
            id=tournament_id or identity.source_tournament_id, name="Tournament",
            uniqueTournament=dict(id=identity.source_unique_tournament_id, name="League"),
            category=dict(name="Country", sport=dict(name="Football", id=1)),
        ),
    )


class Provider:
    """Serve stored bodies through the real client routes; an absent route is a 404."""

    open_tournament_seasons = SofaScoreAPI.open_tournament_seasons
    open_season_events = SofaScoreAPI.open_season_events
    normalize_event_payload = staticmethod(normalize_event_payload)

    def __init__(self):
        self.bodies, self.calls = {}, []

    def seasons(self, unique_id, *editions):
        self.bodies[f"/unique-tournament/{unique_id}/seasons"] = {
            "seasons": [dict(id=season_id, year=year) for season_id, year in editions]
        }

    def page(self, unique_id, season, direction, number, events, more=False):
        self.bodies[f"/unique-tournament/{unique_id}/season/{season}/events/{direction}/{number}"] = {
            "events": events, "hasNextPage": more,
        }

    def detail(self, event):
        self.bodies[f"/event/{event['id']}"] = {"event": event}

    def request_json(self, endpoint, params=None):
        self.calls.append(endpoint)
        body = self.bodies.get(endpoint)
        if body is None:
            raise SofaScoreNotFoundException(0, endpoint)
        if isinstance(body, Exception):
            raise body
        return body

    def download_json(self, endpoint, document, params=None):
        document.write(json.dumps(self.request_json(endpoint)).encode())
