from types import SimpleNamespace

from scripts.development.canonical.compute_season_standings import _no_results_message


def test_an_empty_table_points_a_season_id_to_its_year():
    seasons = {104612: SimpleNamespace(year=2026, name="CBA 26/27"), 2026: SimpleNamespace(year=2026, name="x")}
    session = SimpleNamespace(get=lambda _model, key: seasons.get(key))
    competition = SimpleNamespace(display_name="China CBA")

    assert _no_results_message(session, competition, 104612).endswith(
        "104612 is the id of season CBA 26/27; use --season-year 2026.")
    assert _no_results_message(session, competition, 1999) == "No stored results for China CBA in season year 1999."
