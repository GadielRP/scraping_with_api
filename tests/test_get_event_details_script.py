from types import SimpleNamespace

from scripts.development.sofascore import get_event_details


def _finished_event():
    return {
        "id": 16782259,
        "status": {
            "code": 100,
            "description": "Ended",
            "type": "finished",
        },
        "tournament": {
            "category": {
                "sport": {"name": "Football"},
            },
        },
        "homeScore": {"current": 2, "normaltime": 2},
        "awayScore": {"current": 1, "normaltime": 1},
        "winnerCode": 1,
        "startTimestamp": 1700000000,
    }


def test_persist_event_details_writes_finished_result(monkeypatch):
    normalized = {"event": {"id": 16782259}}
    persisted = SimpleNamespace(id=315948)
    writes = []

    monkeypatch.setattr(get_event_details, "normalize_event_payload", lambda response: normalized)
    monkeypatch.setattr(get_event_details.EventRepository, "upsert_event", lambda event_data: persisted)

    def capture(results):
        writes.extend(results)
        return {315948}

    monkeypatch.setattr(get_event_details.ResultRepository, "batch_upsert_results", capture)

    result = get_event_details.persist_event_details(_finished_event())

    assert result is persisted
    assert len(writes) == 1
    event_id, result_data = writes[0]
    assert event_id == 315948
    assert result_data["home_score"] == 2
    assert result_data["away_score"] == 1
    assert result_data["winner"] == "1"


def test_persist_event_details_does_not_write_unfinished_result(monkeypatch):
    response = _finished_event()
    response["status"] = {"code": 6, "description": "1st half", "type": "inprogress"}
    writes = []

    monkeypatch.setattr(
        get_event_details,
        "normalize_event_payload",
        lambda event: {"event": {"id": 16782259}},
    )
    monkeypatch.setattr(
        get_event_details.EventRepository,
        "upsert_event",
        lambda event_data: SimpleNamespace(id=315948),
    )
    monkeypatch.setattr(
        get_event_details.ResultRepository,
        "batch_upsert_results",
        lambda results: writes.extend(results) or set(),
    )

    get_event_details.persist_event_details(response)

    assert writes == []
