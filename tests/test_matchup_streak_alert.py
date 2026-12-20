from types import SimpleNamespace

from modules.alerts.formatters.matchup_streak_alert import create_matchup_streak_message


def test_alert_prints_each_section_once_and_shows_the_draws_of_the_table():
    streak = SimpleNamespace(
        event_id=1, sport="Football", participants="Hull City vs Tottenham", competition_name="Premier League",
        minutes_until_start=5, discovery_source="test",
        home_team_name="Hull City", away_team_name="Tottenham",
        one_open=None, one_final=None, x_open=None, x_final=None, two_open=None, two_final=None,
        h2h_matchup_matches_analyzed=0, h2h_matchup_matches=[],
        h2h_matchup_home_wins=0, h2h_matchup_away_wins=0, h2h_matchup_draws=0,
        h2h_matchup_home_win_rate=0, h2h_matchup_away_win_rate=0, h2h_matchup_draw_rate=0,
        home_team_wins=5, home_team_losses=3, home_team_draws=6,
        away_team_wins=5, away_team_losses=4, away_team_draws=0,
        home_team_results=[], away_team_results=[], home_team_batches=[], away_team_batches=[],
        home_team_final_real_ranking=0, away_team_final_real_ranking=0,
    )
    table = {
        "Hull City": {"rank": 11, "points": 21, "wins": 5, "draws": 6, "losses": 3, "gp": 14},
        "Tottenham": {"rank": 12, "points": 15, "wins": 5, "draws": 0, "losses": 4, "gp": 9},
    }
    event = SimpleNamespace(
        event_id=1, sport="Football", participants_label="Hull City vs Tottenham",
        competition=SimpleNamespace(current_standings=table),
    )

    message = create_matchup_streak_message(streak, event)

    assert "Hull City: #11, 21 pts (5W-6D-3L), GP:14\n" in message
    assert "Tottenham: #12, 15 pts (5W-4L), GP:9\n" in message
    for section in ("📈 H2H (Last 2 Years):", "Total Matches:", "📊 Season Form:", "📈 Historical Form:"):
        assert message.count(section) == 1, section
