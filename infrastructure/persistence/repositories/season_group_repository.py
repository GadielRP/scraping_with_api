"""Canonical identities and atomic replacement of one competition's season draw."""

from dataclasses import dataclass

from sqlalchemy import delete, select
from sqlalchemy.orm import Session

from infrastructure.persistence.models import Competition, Event, Participant, Season, SeasonGroupMembership
from modules.competition.competition_identity import CompetitionIdentity
from .competition_repository import CompetitionRepository


@dataclass(frozen=True)
class GroupEdition:
    competition_id: int
    season_id: int
    year: int
    identity: CompetitionIdentity

    def _scope(self, model):
        return (model.competition_id == self.competition_id, model.season_id == self.season_id)

    def memberships(self, session: Session) -> dict[int, str]:
        return dict(session.execute(select(
            SeasonGroupMembership.participant_id, SeasonGroupMembership.group_name,
        ).where(*self._scope(SeasonGroupMembership))).all())

    def resolve_participants(self, session: Session, groups: dict[int, str]) -> dict[int, str]:
        ids = dict(session.execute(select(
            Participant.source_participant_id, Participant.participant_id,
        ).where(Participant.source == self.identity.source, Participant.source_participant_id.in_(groups))).all())
        missing = groups.keys() - ids.keys()
        if missing:
            raise ValueError(f"Missing local participants for source IDs {sorted(missing)}")
        observed = session.execute(select(Event.home_participant_id, Event.away_participant_id).where(
            *self._scope(Event), Event.round == "regular_season",
        ))
        absent = {team for match in observed for team in match} - set(ids.values())
        if absent:
            raise ValueError(f"Draw missing observed local participant IDs {sorted(absent, key=str)}")
        return {ids[team]: name for team, name in groups.items()}

    def publish(self, session: Session, groups: dict[int, str], *, replace: bool) -> None:
        if replace:
            session.execute(delete(SeasonGroupMembership).where(*self._scope(SeasonGroupMembership)))
        session.add_all(SeasonGroupMembership(
            competition_id=self.competition_id, season_id=self.season_id,
            participant_id=team, group_name=name,
        ) for team, name in groups.items())


def read_group_editions(
    session: Session, identities: tuple[CompetitionIdentity, ...], season_id: int, *, pending_only: bool,
) -> list[GroupEdition]:
    """Only editions with local regular-season events can receive a draw."""
    ids = CompetitionRepository.get_local_ids_for_identities(session, identities)
    query = select(Competition.competition_id, Competition.source_tournament_id, Season.year).select_from(
        Event
    ).join(Competition, Competition.competition_id == Event.competition_id).join(
        Season, Season.id == Event.season_id,
    ).where(Event.competition_id.in_(ids), Event.season_id == season_id, Event.round == "regular_season")
    if pending_only:
        published = select(SeasonGroupMembership.participant_id).where(
            SeasonGroupMembership.competition_id == Competition.competition_id,
            SeasonGroupMembership.season_id == season_id,
        ).exists()
        query = query.where(~published)
    by_tournament = {identity.source_tournament_id: identity for identity in identities}
    return [GroupEdition(local_id, season_id, year, by_tournament[tournament_id])
            for local_id, tournament_id, year in session.execute(query.distinct())]
