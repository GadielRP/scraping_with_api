"""Standings helpers for SofaScore."""

from __future__ import annotations

import logging
import re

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


def extract_season_groups(
    tables: list[dict], competition: CompetitionIdentity, year: int,
) -> list[tuple[str, list[int]]]:
    """Read only the draw for one regular tournament in a possibly shared season response."""
    groups = []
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
        match = re.fullmatch(r"(?:Group|Grupo)\s+([A-Z])", label, re.IGNORECASE)
        if not match or table.get("type") != "total":
            continue
        teams = []
        for row in table.get("rows") or ():
            team_id = (row.get("team") or {}).get("id")
            if type(team_id) is not int or team_id <= 0:
                raise ValueError(f"Invalid team ID in {name}")
            teams.append(team_id)
        groups.append((f"Group {match[1].upper()}", teams))
    return groups
