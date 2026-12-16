"""Check or publish a season draw from SofaScore or a get_standings debug capture."""

import argparse
import json
import logging
from pathlib import Path

from modules.sofascore import api_client
from modules.standings.group_sync import sync_all_pending_groups, sync_season_groups


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("season_id", type=int, nargs="?")
    parser.add_argument("unique_tournament_id", type=int, nargs="?")
    parser.add_argument("--all-pending", action="store_true", help="Check all missing draws for stored regular seasons")
    parser.add_argument("--tournament-id", type=int, help="Limit to one regular competition")
    parser.add_argument("--input", type=Path, help="Read a saved standings response instead of calling SofaScore")
    parser.add_argument("--apply", action="store_true", help="Publish valid missing draws (default is read-only)")
    parser.add_argument("--replace", action="store_true", help="Replace a reviewed draw for --tournament-id")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    if args.all_pending:
        if any(value is not None for value in (args.season_id, args.unique_tournament_id, args.tournament_id, args.input)) or args.replace:
            parser.error("--all-pending can only be combined with --apply")
        if not sync_all_pending_groups(api_client.get_standings_response, apply=args.apply):
            parser.exit(1, "Some draws remain pending. Review the warnings before retrying.\n")
        return
    if args.season_id is None or args.unique_tournament_id is None:
        parser.error("Provide season_id and unique_tournament_id, or use --all-pending")
    if args.replace and (not args.apply or not args.tournament_id):
        parser.error("--replace requires --apply and --tournament-id")
    logging.info("Checking family=%s season=%s source=%s apply=%s", args.unique_tournament_id,
                 args.season_id, args.input or "SofaScore", args.apply)

    def fetch(season_id, unique_tournament_id):
        if args.input is None:
            return api_client.get_standings_response(season_id, unique_tournament_id)
        payload = json.loads(args.input.read_text(encoding="utf-8-sig"))
        return payload.get("standings") if isinstance(payload, dict) else payload

    if not sync_season_groups(fetch, args.unique_tournament_id, args.season_id, apply=args.apply,
                              tournament_id=args.tournament_id, replace=args.replace):
        parser.exit(1, "Could not validate every requested draw. Check the competition and season IDs.\n")


if __name__ == "__main__":
    main()
