"""Standings helpers for SofaScore."""

from __future__ import annotations

import logging
import re

from modules.competition.competition_group_memberships import SeasonGroups
from modules.competition.competition_identity import CompetitionIdentity

from .exceptions import SofaScoreNotFoundException

logger = logging.getLogger(__name__)


def get_standings_response(client, season_id: int, unique_tournament_id: int) -> list[dict] | None:
    endpoint = f"/unique-tournament/{unique_tournament_id}/season/{season_id}/standings/total"
    logger.info("✈️ Fetching SofaScore standings endpoint %s", endpoint)
    try:
        response = client.request_json(endpoint)
    except SofaScoreNotFoundException:
        logger.warning(
            "No standings source endpoint for season=%s unique_tournament=%s",
            season_id,
            unique_tournament_id,
        )
        return None

    if not isinstance(response, dict) or not isinstance(response.get("standings"), list):
        logger.error("No standings found for season %s and uniquetournament %s", season_id, unique_tournament_id)
        return None

    return response["standings"]


def _table_label(label: str) -> tuple[str, bool] | None:
    """Return the canonical name and whether the table describes a division."""
    group = re.fullmatch(r"(?:Group|Grupo)\s+([A-Z])", label, re.IGNORECASE)
    if group:
        return f"Group {group[1].upper()}", False
    if label.endswith(" Conference"):
        return label.removesuffix(" Conference"), False
    if label.endswith(" Division"):
        return label.removesuffix(" Division"), True
    for prefix, short in (("American League", "AL"), ("National League", "NL"), ("AFC", "AFC"), ("NFC", "NFC")):
        if label == prefix:
            return short, False
        if label.startswith(prefix + " "):
            return short + label[len(prefix):], True
    return None


def extract_season_groups(
    tables: list[dict], competition: CompetitionIdentity, year: int,
) -> SeasonGroups:
    """Read only the draw for one regular tournament in a possibly shared season response."""
    draw = SeasonGroups()
    for table in tables:
        tournament = table.get("tournament") or {}
        if tournament.get("id") != competition.source_tournament_id:
            continue
        if (tournament.get("uniqueTournament") or {}).get("id") != competition.source_unique_tournament_id:
            raise ValueError("Tournament family does not match the requested edition")
        name = table.get("name") or ""
        if any(int(value) != year for value in re.findall(r"\b20\d{2}\b", name)):
            raise ValueError(f"Table {name!r} does not belong to {year}")
        # Annual and average tables share the tournament ID, type and isGroup flag.
        label = name.rsplit(",", 1)[-1].strip()
        parsed = _table_label(label)
        if not parsed or table.get("type") != "total":
            continue
        if any(int(start) != year % 100 for start in re.findall(r"\b(\d{2})/\d{2}\b", name)):
            raise ValueError(f"Table {name!r} does not belong to {year}")
        key, is_division = parsed
        tables_by_name = draw.divisions if is_division else draw.groups
        if key in tables_by_name:
            raise ValueError(f"Duplicate standings table {name!r}")
        teams = []
        for row in table.get("rows") or ():
            team_id = (row.get("team") or {}).get("id")
            if type(team_id) is not int or team_id <= 0:
                raise ValueError(f"Invalid team ID in {name}")
            teams.append(team_id)
        tables_by_name[key] = teams
    return draw
