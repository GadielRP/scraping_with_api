from contextlib import nullcontext
from datetime import timedelta
import sys
from unittest.mock import Mock

from sqlalchemy import create_engine
from sqlalchemy.orm import Session

from infrastructure.persistence.models import Event, EventSourceMapping, Result
from scripts.maintenance.sofascore import backfill_missing_sofascore_results as backfill
from shared.temporal import utc_now


def test_targeted_backfill_only_fetches_missing_mature_local_ids(monkeypatch):
    engine = create_engine("sqlite://")
    for model in (Event, EventSourceMapping, Result):
        model.__table__.create(engine)
    with Session(engine) as session:
        for event_id in range(1, 6):
            session.add(Event(id=event_id, slug="final", sport="Football", competition="Cup",
                              home_team="A", away_team="B", round="final",
                              starts_at=utc_now() - timedelta(hours=1 if event_id == 4 else 48)))
            session.add(EventSourceMapping(event_id=event_id, source="sofascore",
                                           source_event_id=str(100 + event_id)))
        session.add(Result(event_id=3, home_score=0, away_score=0))
        session.commit()
        monkeypatch.setattr(backfill.db_manager, "get_session", lambda: nullcontext(session))
        monkeypatch.setattr(sys, "argv", ["backfill", "--event-ids", "2", "2", "3", "4", "5"])
        fetched, observed = [], []
        save = Mock(return_value={2})
        delete = Mock()

        def fetch(source_id, **options):
            assert not options["update_event_info"]
            fetched.append((options["canonical_event_id"], source_id))
            if source_id == 105:
                options["deferred_deletion_event_ids"].add(5)
                return None
            return {"home_score": 2, "away_score": 1, "winner": "1"}

        monkeypatch.setattr(backfill.api_client, "get_event_results", fetch)
        monkeypatch.setattr(backfill.ResultRepository, "batch_upsert_results", save)
        monkeypatch.setattr(backfill.sport_observation_service, "process_result_observations",
                            lambda event, result: observed.append(event.id))
        monkeypatch.setattr(backfill.EventRepository, "batch_delete_events", delete)
        assert backfill.main() == 1  # ID 5 has no usable response.
        assert fetched == [(2, 102), (5, 105)]
        save.assert_called_once_with([(2, {"home_score": 2, "away_score": 1, "winner": "1"})])
        assert observed == [2]
        delete.assert_not_called()
