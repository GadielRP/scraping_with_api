"""Canonical identities and atomic replacement of one competition's season draw."""

from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import delete, select
from sqlalchemy.orm import Session

from infrastructure.persistence.models import Competition, Event, Participant, Season, SeasonGroupMembership
from modules.competition.competition_group_memberships import Membership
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

    def other_regular_seasons(self, session: Session) -> list[int]:
        """Provider season IDs that also contribute to the same regular table."""
        return list(session.scalars(select(Event.season_id).join(Season, Season.id == Event.season_id).where(
            Event.competition_id == self.competition_id, Season.year == self.year,
            Event.round == "regular_season", Event.season_id != self.season_id,
        ).distinct()))

    def memberships(self, session: Session) -> dict[int, Membership]:
        rows = session.scalars(select(SeasonGroupMembership).where(*self._scope(SeasonGroupMembership)))
        return {row.participant_id: Membership(row.group_name, row.division_name) for row in rows}

    def resolve_participants(self, session: Session, groups: dict[int, Membership]) -> dict[int, Membership]:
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
        return {ids[team]: membership for team, membership in groups.items()}

    def publish(self, session: Session, groups: dict[int, Membership], *, replace: bool) -> None:
        if replace:
            session.execute(delete(SeasonGroupMembership).where(*self._scope(SeasonGroupMembership)))
        session.add_all(SeasonGroupMembership(
            competition_id=self.competition_id, season_id=self.season_id,
            participant_id=team, group_name=membership.group, division_name=membership.division,
        ) for team, membership in groups.items())


def read_group_editions(
    session: Session, identities: tuple[CompetitionIdentity, ...], season_id: int | None, *, pending_only: bool,
    starts_before: datetime | None = None,
) -> list[GroupEdition]:
    """Only editions with local regular-season events can receive a draw."""
    ids = CompetitionRepository.get_local_ids_for_identities(session, identities)
    query = select(Competition.competition_id, Competition.source_unique_tournament_id,
                   Competition.source_tournament_id, Season.id, Season.year).select_from(
        Event
    ).join(Competition, Competition.competition_id == Event.competition_id).join(
        Season, Season.id == Event.season_id,
    ).where(Event.competition_id.in_(ids), Event.round == "regular_season")
    if season_id is not None:
        query = query.where(Event.season_id == season_id)
    if starts_before is not None:
        query = query.where(Event.starts_at <= starts_before)
    if pending_only:
        published = select(SeasonGroupMembership.participant_id).where(
            SeasonGroupMembership.competition_id == Competition.competition_id,
            SeasonGroupMembership.season_id == Season.id,
        ).exists()
        query = query.where(~published)
    by_tournament = {(i.source_unique_tournament_id, i.source_tournament_id): i for i in identities}
    return [GroupEdition(local_id, sid, year, by_tournament[family, tournament_id])
            for local_id, family, tournament_id, sid, year in session.execute(query.distinct())]
