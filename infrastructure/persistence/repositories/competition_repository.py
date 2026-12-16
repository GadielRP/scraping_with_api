from typing import Collection

from sqlalchemy import tuple_
from modules.competition.competition_identity import CompetitionIdentity
from sqlalchemy.orm import Session

from infrastructure.persistence.models import Competition, Season


class CompetitionRepository:
    """Repository for normalized event competitions."""

    @staticmethod
    def get_identity_for_local_id(session: Session, competition_id: int) -> CompetitionIdentity | None:
        row = session.query(Competition.source, Competition.source_unique_tournament_id,
                            Competition.source_tournament_id, Competition.display_name,
                            Competition.canonical_name).filter(
            Competition.competition_id == competition_id,
        ).first()
        if row is None or row.source_unique_tournament_id is None:
            return None
        return CompetitionIdentity(source=row.source,
                                   source_unique_tournament_id=row.source_unique_tournament_id,
                                   source_tournament_id=row.source_tournament_id,
                                   competition_name=row.display_name or row.canonical_name)

    @staticmethod
    def get_local_ids_for_identities(
        session: Session, identities: Collection[CompetitionIdentity],
    ) -> tuple[int, ...]:
        """Resolve provider references in the current database, without fixed PKs."""
        keys = [(i.source, i.source_unique_tournament_id, i.source_tournament_id) for i in identities]
        if not keys:
            return ()
        rows = session.query(Competition.competition_id).filter(
            tuple_(Competition.source, Competition.source_unique_tournament_id,
                   Competition.source_tournament_id).in_(keys),
        ).order_by(Competition.competition_id).all()
        return tuple(row[0] for row in rows)

    @staticmethod
    def get_source_competition_id_pairs(
        session: Session,
        *,
        source: str,
        competition_ids: Collection[int],
    ) -> set[tuple[int, int | None]]:
        """Get provider tournament ID pairs for canonical competitions."""
        ids = tuple(int(value) for value in competition_ids)
        if not ids:
            return set()
        values = (
            session.query(
                Competition.source_tournament_id,
                Competition.source_unique_tournament_id,
            )
            .filter(
                Competition.source == source,
                Competition.competition_id.in_(ids),
            )
            .all()
        )
        return {
            (int(tournament_id), int(unique_tournament_id) if unique_tournament_id is not None else None)
            for tournament_id, unique_tournament_id in values
            if tournament_id is not None
        }


def get_competition_profile_for_local_id(
    competition_id: int | None, season_year: int | None = None, season_id: int | None = None,
):
    """Resolve a database foreign key before consulting portable sporting rules."""
    if competition_id is None:
        return None
    from infrastructure.persistence.database import db_manager
    from modules.competition.competition_profiles import get_competition_profile

    with db_manager.SessionLocal() as session:
        identity = CompetitionRepository.get_identity_for_local_id(session, competition_id)
        if season_year is None and season_id is not None:
            season_year = session.query(Season.year).filter(Season.id == season_id).scalar()
    return get_competition_profile(identity, season_year)
