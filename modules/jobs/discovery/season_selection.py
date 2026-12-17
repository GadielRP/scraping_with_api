"""Choose which provider seasons of a tournament are worth reading now."""

from infrastructure.network.json_document import document_entries
from infrastructure.persistence.repositories import SeasonRepository


def select_seasons(client, unique_tournament_id: int) -> list[int]:
    """Latest editions published by the provider, plus the latest ones already stored.

    The provider announces a new edition before any of its events is stored, and can do so while
    the stored edition is still being played. Editions of one year are read together, like the
    NBA regular season and the NBA Cup.
    """
    published = {}
    with client.open_tournament_seasons(unique_tournament_id) as document:
        for season in document_entries(document, "seasons"):
            year = SeasonRepository._parse_year(season.get("year"))
            if season.get("id") and year is not None:
                published[int(season["id"])] = year
    latest = max(published.values(), default=None)
    seasons = {season_id for season_id, year in published.items() if year == latest}
    return sorted(seasons | SeasonRepository.latest_season_ids("sofascore", unique_tournament_id))
