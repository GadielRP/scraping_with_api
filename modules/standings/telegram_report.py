"""Telegram reports for standings, fair play and qualification berths."""

import html
import logging
import os
from datetime import datetime
from typing import Dict, List, Sequence

from infrastructure.network.telegram import send_telegram_message
from infrastructure.settings import Config
from modules.competition.berth_allocation_engine.models import BerthAllocation
from modules.competition.berth_allocation_engine.relegation_engine import division_retention_table_zones
from modules.competition.competitive_rules import CompetitionRules
from modules.competition.rule_terms import BerthResolution, BerthType, TournamentFinalStatus
from modules.competition.season_aggregate import SeasonStanding
from modules.standings.season_aggregate import select_aggregate_standings_policy
from shared.temporal import in_timezone

logger = logging.getLogger(__name__)


def _format_standing_line(team_name: str, stats: Dict) -> str:
    """Format a single standings row using canonical fields."""
    pos = stats.get("rank") or "?"
    pts = stats.get("points", 0)
    wins = stats.get("wins", 0)
    draws = stats.get("draws", 0)
    losses = stats.get("losses", 0)
    gd = stats.get("diff", 0)
    gd_str = "?" if gd is None else f"+{gd}" if gd > 0 else str(gd)
    games = stats.get("gp", 0)
    pct = stats.get("pct")
    metric = stats.get("ranking_metric")
    ot_losses = stats.get("ot_losses", 0)
    ties = stats.get("ties", 0)

    gf = stats.get("goals_for", 0)
    ga = stats.get("goals_against", 0)
    if gf is None or ga is None:
        gf = ga = "?"

    if pct is not None and metric in {"WIN_PERCENTAGE", "WINS"}:
        record = f"{wins}W-{losses}L" + (f"-{ties}T" if ties else "")
        percentage = f"{pct:.3f}".removeprefix("0")
        return f"#{pos} {team_name}: {percentage} ({record}) GP:{games} GF:{gf} GA:{ga} DIFF:{gd_str}"
    if ot_losses > 0:
        return f"#{pos} {team_name}: {pts}pts ({wins}W-{losses}L-{ot_losses}OTL) GP:{games} GF:{gf} GA:{ga} DIFF:{gd_str}"
    line = f"#{pos} {team_name}: {pts}pts ({wins}W-{draws}D-{losses}L, GP:{games}) GF:{gf} GA:{ga} DIFF:{gd_str}"
    if "yellow_cards" in stats or "red_cards" in stats:
        yellow = stats.get("yellow_cards")
        red = stats.get("red_cards")
        line += f" YC:{yellow if yellow is not None else '?'} RC:{red if red is not None else '?'}"
    return line


def format_season_standings_title(competition_name: str, season_year: int, season_ids: Sequence[int]) -> str:
    """Identify the season and the provider season IDs represented in its results."""
    ids = ", ".join(map(str, season_ids)) or "none"
    return f"{competition_name} | year={season_year} | season_ids={ids}"


def format_completion_ratio(ratio: float | None) -> str:
    if ratio is None:
        return "n/a"
    label = f"{ratio:.1%}"
    if ratio < 1.0 and label == "100.0%":
        precise = f"{ratio:.2%}"
        return "menos del 100%" if precise == "100.00%" else precise
    return label


def format_standings_table_for_telegram(
    standings: Dict[str, Dict],
    title: str,
) -> str:
    """Format standings data into a Telegram-friendly table."""
    message = f"STANDINGS: <b>{title}</b>\n\n"
    if any("yellow_cards" in stats or "red_cards" in stats for stats in standings.values()):
        message += "YC: amarillas · RC: rojas\n\n"
    has_groups = any((stats.get("group") or stats.get("conference")) for stats in standings.values())
    ordered = sorted(standings.items(), key=lambda item: item[1].get("ranking_order") or item[1].get("rank") or 999)

    if not has_groups:
        for team_name, stats in ordered:
            message += _format_standing_line(team_name, stats) + "\n"
        return message

    grouped_standings: Dict[str, List[tuple]] = {}
    for team_name, stats in ordered:
        group_name = stats.get("group") or stats.get("conference") or "UNKNOWN"
        grouped_standings.setdefault(group_name, []).append((team_name, stats))

    for group_name in sorted(grouped_standings, key=lambda name: (name == "UNKNOWN", name.casefold())):
        message += f"<b>{group_name}</b>\n"
        for team_name, stats in grouped_standings[group_name]:
            message += _format_standing_line(team_name, stats) + "\n"
        message += "\n"

    return message


def format_fair_play_table_for_telegram(
    standings: Dict[str, Dict],
    title: str,
    *,
    break_ties_on_red_cards: bool = False,
) -> str | None:
    """Format the currently available football fair-play ranking."""
    if not any(
        stats.get("fair_play_points") is not None
        and "fair_play_games_counted" in stats
        for stats in standings.values()
    ):
        return None

    message = f"FAIR PLAY: <b>{title}</b>\n\n"
    message += (
        "Orden: menos puntos · YC: amarillas · RC: rojas · "
        "2A: expulsiones por doble amarilla · RD: rojas directas · GP: jugados\n\n"
    )
    def red_cards(stats):
        return (stats.get("second_yellow_dismissals") or 0) + (stats.get("direct_red_cards") or 0)

    ordered = sorted(
        standings.items(),
        key=lambda item: (
            item[1].get("fair_play_points") is None,
            item[1].get("fair_play_points") if item[1].get("fair_play_points") is not None else 0,
            red_cards(item[1]) if break_ties_on_red_cards else 0,
            item[0].casefold(),
        ),
    )
    for position, (team_name, stats) in enumerate(ordered, start=1):
        score = stats.get("fair_play_points")
        coverage = stats.get("fair_play_games_counted", 0)
        games = stats.get("fair_play_games_expected", stats.get("games_played", 0))
        yellow = stats.get("yellow_cards")
        red = stats.get("red_cards")
        dismissals = stats.get("second_yellow_dismissals")
        direct_reds = stats.get("direct_red_cards")
        if break_ties_on_red_cards:
            standalone = stats.get("standalone_yellow_cards")
            yellow = standalone + 2 * dismissals if standalone is not None else None
            red = red_cards(stats) if direct_reds is not None else None
        message += (
            f"#{position} {team_name}: FP:{score if score is not None else '?'} "
            f"YC:{yellow if yellow is not None else '?'} "
            f"RC:{red if red is not None else '?'} "
            f"2A:{dismissals if dismissals is not None else '?'} "
            f"RD:{direct_reds if direct_reds is not None else '?'} "
            f"GP:{coverage}/{games}\n"
        )
    return message


def format_annual_standings_table_for_telegram(
    standings: Sequence[SeasonStanding],
    title: str,
) -> str:
    """Format a shared season aggregate table using the standard standings rows."""
    message = f"STANDINGS: <b>{title}</b>\n\n"
    ordered_standings = sorted(
        standings,
        key=lambda item: (item.rank is None, item.rank or 0, item.name.casefold()),
    )
    for row in ordered_standings:
        stats = {
            "rank": row.rank,
            "points": row.points,
            "wins": row.wins,
            "draws": row.draws,
            "losses": row.losses,
            "gp": row.games_played,
            "goals_for": row.goals_for,
            "goals_against": row.goals_against,
            "diff": row.goal_diff,
        }
        message += _format_standing_line(row.name, stats) + "\n"
    return message


def format_berth_allocation_for_telegram(
    allocation, title: str, *, season_year: int, retention_zones=(), relegated=(), relegation_projected: bool = False,
) -> str:
    """Which clubs of ``season_year`` reach which competition, from ``CompetitionContext.berth_allocation``."""
    by_destination: Dict[str, List[tuple[int | None, str]]] = {}
    by_phase: Dict[str, List[tuple[int | None, str]]] = {}
    for berth in allocation.berths:
        destination = berth.destination
        competition = destination.destination_competition_identity
        label = html.escape(
            (competition.competition_name if competition else None) or "Destino sin identificar"
        )
        stage = destination.destination_round or destination.destination_phase
        if stage:
            label += f" ({stage})"
        if berth.ranking_group:
            label += f" · {html.escape(berth.ranking_group.upper())}"
        source = html.escape(berth.source.competition_name or "torneo")
        holder = berth.participant
        position = berth.table_rank
        if berth.resolution is BerthResolution.UNAWARDED:
            line = f"sin plaza · {source}"
            final = berth.tournament_final_evidence
            if final and final.winner and final.winner.source_participant_name:
                line += f" ({html.escape(final.winner.source_participant_name)})"
        elif holder is None:
            line = f"pendiente · {source}: {html.escape(str(berth.issue or berth.resolution))}"
            final = berth.tournament_final_evidence
            if berth.issue == TournamentFinalStatus.MISSING_RESULT and final and final.event_id is not None:
                line += f" · event_id={final.event_id}"
            if berth.seed is not None:
                line = f"Sembrado {berth.seed} · {line}"
            elif berth.berth_type is BerthType.PHASE and position is not None:
                line = f"Puesto {position} · {line}"
        else:
            name = html.escape(holder.source_participant_name or f"#{holder.source_participant_id}")
            line = f"#{position} {name}" if position is not None else name
            if berth.seed is not None:
                line += f" · sembrado {berth.seed}"
            if berth.berth_type is BerthType.TOURNAMENT:
                line += f" · {source}"
            if berth.resolution is BerthResolution.CONFIRMED:
                line += " ✓"
            elif berth.issue:
                line += f" ({html.escape(str(berth.issue))})"
        sections = by_phase if berth.berth_type is BerthType.PHASE else by_destination
        sections.setdefault(label, []).append((position, line))

    heading = (
        f"PLAZAS PARA {allocation.destination_season_year} · TEMPORADA {season_year}"
        if by_destination or not by_phase else f"PLAZAS · FASES DE LA TEMPORADA {season_year}"
    )
    message = (
        f"{heading}: <b>{html.escape(title)}</b>\n"
        "✓ confirmada · sin marca: proyectada\n"
    )
    for sections in (by_destination, by_phase):
        if sections is by_phase and by_destination and by_phase:
            message += "\n<b>FASES DE ESTA TEMPORADA</b>\n"
        for label, rows in sections.items():
            ordered = sorted(rows, key=lambda row: (row[0] is None, row[0]))
            message += f"\n<b>{label}</b>\n" + "\n".join(line for _, line in ordered) + "\n"
    if retention_zones or relegated:
        suffix = " (proyección)" if relegation_projected else ""
        zones = retention_zones or (("DESCENSO DIRECTO", relegated),)
        for label, rows in zones:
            message += f"\n<b>{html.escape(label)}{suffix}</b>\n"
            for row in rows:
                club = row.participant
                name = html.escape(club.source_participant_name or f"#{club.source_participant_id}")
                message += f"#{row.rank} {name}\n"
    return message


def send_berth_allocation_debug(
    allocation: BerthAllocation,
    title: str,
    *,
    season_year: int,
    profile: CompetitionRules | None,
    current_standings: Dict[str, Dict] | None,
) -> None:
    """Send the pre-start allocation to the personal debug chat."""
    if not debug_standings_enabled():
        return
    first_row = next(iter((current_standings or {}).values()), {})
    current_completion = first_row.get("season_completion_ratio")
    completion = current_completion
    if allocation.table is not None and profile is not None and profile.qualification_sources is not None:
        shared = profile.qualification_sources.shared_table
        if shared is not None:
            completion, _ = select_aggregate_standings_policy(shared, (row.games_played for row in allocation.table))
    completion_label = format_completion_ratio(completion)
    message = format_berth_allocation_for_telegram(
        allocation, f"{title} | completion={completion_label}", season_year=season_year,
        retention_zones=division_retention_table_zones(profile, current_standings) if profile is not None else (),
        relegation_projected=current_completion != 1.0,
    )
    send_telegram_message(message, os.environ["PERSONAL_CHAT_ID"])


def send_argentina_standings_debug(
    *,
    current_standings: Dict[str, Dict] | None,
    annual_table: Sequence[SeasonStanding],
    kickoff: datetime,
    season_year: int,
) -> None:
    """Send Argentina's edition, annual, and available fair-play tables together."""
    chat_id = os.getenv("PERSONAL_CHAT_ID", "")
    if not chat_id:
        logger.warning("PERSONAL_CHAT_ID not configured - skipping Argentina standings debug")
        return

    date_label = in_timezone(kickoff, Config.TIMEZONE).strftime("%Y-%m-%d %H:%M")
    if current_standings:
        current_message = format_standings_table_for_telegram(
            current_standings, f"ARGENTINA CLAUSURA (at {date_label})",
        )
        send_telegram_message(current_message, chat_id)

    if annual_table:
        annual_message = format_annual_standings_table_for_telegram(
            annual_table, f"ARGENTINA ANNUAL {season_year} (at {date_label})",
        )
        send_telegram_message(annual_message, chat_id)

    if current_standings:
        fair_play_message = format_fair_play_table_for_telegram(
            current_standings, f"ARGENTINA FAIR PLAY (at {date_label})", break_ties_on_red_cards=True,
        )
        if fair_play_message:
            send_telegram_message(fair_play_message, chat_id)


def debug_standings_enabled() -> bool:
    """Return whether Telegram debug output can be attempted."""
    return bool(Config.TELEGRAM_BOT_TOKEN and os.getenv("PERSONAL_CHAT_ID", ""))
