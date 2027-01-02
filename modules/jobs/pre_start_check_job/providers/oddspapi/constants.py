"""Provider-level constants for the Oddspapi pre-start odds flow."""

ODDSPAPI_SOURCE = "oddspapi"
ODDSPAPI_INGESTION_SOURCE = "oddspapi_pre_start"
ODDSPAPI_CURRENT_ODDS_ENDPOINT = "odds"
ODDSPAPI_HISTORICAL_ODDS_ENDPOINT = "historical-odds"
# TEMPORARY (since 2027-01-01): normally 5. OddsPapi marks fixtures as live before
# kickoff and rejects /odds at T-5 (403 RESTRICTED_ACCESS). Set it back to 5 once the
# provider fixes it; nothing else has to change.
RESTRICTED_CAPTURE_MINUTE = 10
ODDSPAPI_PRE_START_ODDS_ENDPOINTS = frozenset(
    {
        ODDSPAPI_CURRENT_ODDS_ENDPOINT,
        ODDSPAPI_HISTORICAL_ODDS_ENDPOINT,
    }
)
