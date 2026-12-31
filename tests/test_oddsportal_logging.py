import logging
import os
from datetime import datetime

import app.logging_setup as logging_setup
from app.logging_setup import _OddsPortalOnlyFilter


def _record(name: str, *, tagged: bool = False) -> logging.LogRecord:
    record = logging.LogRecord(
        name=name,
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="test",
        args=(),
        exc_info=None,
    )
    if tagged:
        record.oddsportal = True
    return record


def test_oddsportal_filter_accepts_scraper_owned_namespaces():
    log_filter = _OddsPortalOnlyFilter()

    accepted_names = (
        "oddsportal_scraper",
        "modules.oddsportal.scraper_attempt",
        "modules.jobs.pre_start_check_job.oddsportal_worker",
        "modules.jobs.clean_league_cache.run_clean_league_cache",
        "infrastructure.persistence.repositories.oddsportal_cache_repository",
    )

    assert all(log_filter.filter(_record(name)) for name in accepted_names)


def test_oddsportal_filter_rejects_unrelated_application_logs():
    log_filter = _OddsPortalOnlyFilter()

    rejected_names = (
        "root",
        "shared.runtime_observability",
        "modules.sofascore.event_details",
        "modules.jobs.pre_start_check_job.timing",
        "infrastructure.persistence.repositories.market_repository",
    )

    assert not any(log_filter.filter(_record(name)) for name in rejected_names)


def test_oddsportal_filter_accepts_explicitly_tagged_mixed_module_record():
    log_filter = _OddsPortalOnlyFilter()

    assert log_filter.filter(
        _record(
            "infrastructure.persistence.repositories.market_repository",
            tagged=True,
        )
    )


def test_log_paths_include_year_month_and_week(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        logging_setup,
        "now_in_timezone",
        lambda _tz: datetime(2027, 1, 1, 0, 5),
    )

    assert logging_setup._get_log_path() == os.path.join(
        "logs", "2027", "01_January", "week_1", "sofascore_odds.log"
    )
    assert logging_setup._get_oddsportal_log_path() == os.path.join(
        "logs", "oddsportal", "2027", "01_January", "week_1", "oddsportal.log"
    )


def test_weekly_rotating_handler_creates_year_dir_on_first_write_and_rotates_across_year(
    monkeypatch, tmp_path
):
    monkeypatch.chdir(tmp_path)
    # Simulate legacy layout without a year folder present yet.
    (tmp_path / "logs" / "12_December" / "week_4").mkdir(parents=True)

    current_time = [datetime(2026, 12, 31, 23, 59)]
    monkeypatch.setattr(logging_setup, "now_in_timezone", lambda _tz: current_time[0])

    handler = logging_setup._WeeklyRotatingFileHandler(mode="a", encoding="utf-8")
    try:
        handler.emit(_record("app.test"))
        current_time[0] = datetime(2027, 1, 1, 0, 1)
        handler.emit(_record("app.test"))
    finally:
        handler.close()

    log_2026 = tmp_path / "logs" / "2026" / "12_December" / "week_4" / "sofascore_odds.log"
    log_2027 = tmp_path / "logs" / "2027" / "01_January" / "week_1" / "sofascore_odds.log"
    assert log_2026.read_text(encoding="utf-8").strip() == "test"
    assert log_2027.read_text(encoding="utf-8").strip() == "test"


def test_migrate_legacy_month_dirs_moves_and_merges_existing_logs(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        logging_setup,
        "now_in_timezone",
        lambda _tz: datetime(2027, 1, 1, 0, 5),
    )

    legacy_dec = tmp_path / "logs" / "12_December" / "week_4" / "sofascore_odds.log"
    legacy_dec.parent.mkdir(parents=True)
    legacy_dec.write_text("2026-12-22 00:00:00,000 - root - INFO - old entry\n", encoding="utf-8")

    # Simulate an already-created 2026 file with newer entries that must be appended after legacy.
    existing_2026 = tmp_path / "logs" / "2026" / "12_December" / "week_4" / "sofascore_odds.log"
    existing_2026.parent.mkdir(parents=True)
    existing_2026.write_text("2026-12-31 13:50:00,000 - root - INFO - new entry\n", encoding="utf-8")

    legacy_op = tmp_path / "logs" / "oddsportal" / "11_November" / "week_2" / "oddsportal.log"
    legacy_op.parent.mkdir(parents=True)
    legacy_op.write_text("2026-11-10 10:00:00,000 - oddsportal - INFO - op entry\n", encoding="utf-8")

    logging_setup._migrate_legacy_month_dirs()

    assert not (tmp_path / "logs" / "12_December").exists()
    assert not (tmp_path / "logs" / "oddsportal" / "11_November").exists()
    assert existing_2026.read_text(encoding="utf-8") == (
        "2026-12-22 00:00:00,000 - root - INFO - old entry\n"
        "2026-12-31 13:50:00,000 - root - INFO - new entry\n"
    )
    migrated_op = tmp_path / "logs" / "oddsportal" / "2026" / "11_November" / "week_2" / "oddsportal.log"
    assert migrated_op.read_text(encoding="utf-8") == (
        "2026-11-10 10:00:00,000 - oddsportal - INFO - op entry\n"
    )
