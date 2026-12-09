"""Standings helpers for SofaScore."""

from __future__ import annotations

import logging
from typing import Dict, Optional

from .exceptions import SofaScoreNotFoundException

logger = logging.getLogger(__name__)


def get_standings_response(client, season_id: int, unique_tournament_id: int) -> Optional[Dict]:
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

    if not response or "standings" not in response:
        logger.error("No standings found for season %s and uniquetournament %s", season_id, unique_tournament_id)
        return None

    return response["standings"]
