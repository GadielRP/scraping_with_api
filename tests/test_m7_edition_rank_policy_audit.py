"""Read-only independent audit probes for edition-specific historical ranking consistency."""

from dataclasses import replace
from datetime import timedelta

import pytest

from modules.competition.competitive_rules import EditionStandingsFormat
from modules.competition import competition_ids as ids
from modules.competition.competition_profiles import COMPETITION_PROFILES
from modules.standings import calculator as se
from tests.test_standings_timeline import _FakeDb, _make_league_rows, SEASON_ID, SEASON_START


@pytest.mark.xfail(strict=True, reason="Snapshot ranking policy still uses reference profile size, while M7 progress uses edition size")
def test_same_cutoff_must_use_same_edition_size_for_ranking_and_m7_progress(monkeypatch):
    fake_db = _FakeDb(_make_league_rows()[:2])
    monkeypatch.setattr(se.db_manager, "get_session", fake_db.get_session)

    base = COMPETITION_PROFILES[ids.NBA]
    profile = replace(
        base,
        number_of_teams=10,
        total_regular_season_games=4,
        standings_reference_year=2026,
        edition_standings_formats=(
            EditionStandingsFormat(
                2025, "regular_season", 4, 4,
                "2025-08-01T00:00:00+00:00", "audit_fixture_published_format",
            ),
        ),
    )
    monkeypatch.setattr(se, "get_competition_profile_for_local_id", lambda _: profile)
    cutoff = (SEASON_START + timedelta(days=3)).timestamp()
    progress = {}
    snapshots = se.HistoricalStandingsCalculator().calculate_standings_timeline(
        SEASON_ID, [cutoff], competition_id=174, season_year=2025, progress_by_cutoff=progress,
    )
    assert progress[cutoff].standings_format.number_of_teams == 4
    assert progress[cutoff].ratio == pytest.approx(0.25)
    assert len(snapshots[cutoff]) == 4

    # Regression invariant to enforce: a historical rank must be produced
    # under the same confirmed edition format that produces its M7 progress.
    assert {row["season_completion_ratio"] for row in snapshots[cutoff].values()} == {progress[cutoff].ratio}


def test_reference_profile_size_still_fails_independent_candidate_progress():
    base = COMPETITION_PROFILES[ids.NBA]
    profile = replace(
        base, number_of_teams=10, total_regular_season_games=20,
        standings_reference_year=2026,
        edition_standings_formats=(
            EditionStandingsFormat(
                2025, "regular_season", 11, 20,
                "2025-08-01T00:00:00+00:00", "audit_fixture_published_format",
            ),
        ),
    )
    # The shared standalone completion reader calls the reference-size selector.
    assert se._select_profile_standings_policy([1] * 11, profile, 2025, SEASON_START) == (None, "in_season")
    # But an edition-specific format exists and can produce a meaningful ratio.
    assert profile.resolve_standings_format(2025, "regular_season", SEASON_START, observed_teams=11).number_of_teams == 11
