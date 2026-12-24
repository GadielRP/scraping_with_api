# Daily Discovery

## Calendar and progress

`run_daily_discovery_job()` reconstructs due passes from their configured opening occurrences, initializes missing per-sport progress and retries unfinished sports. The two passes are `anticipada` at 17:07 and `actualizacion` at 08:07 in `Config.TIMEZONE`. Both the fixed triggers and pass openings use these exact times, avoiding the minute multiples of five used by pre-start checks. The scheduler checks every 30 minutes and at both opening times. Periodic checks are relative to the scheduler's interval and are not necessarily aligned to `:00`/`:30`. Startup also runs the heartbeat, so missed starts are recovered without an existing log row. There is no separate 17:10 trigger and no midnight-to-08:07 exclusion.

### Provider date alignment

The target is a UTC calendar date derived from the **original opening occurrence**, not from the retry clock. `anticipada` targets that occurrence's UTC date plus one day; `actualizacion` targets that occurrence's UTC date. Configure opening hours and retry frequency through `SOFASCORE` in `infrastructure/settings/discovery.py` (`daily_advance_time`, `daily_refresh_time`, `daily_check_interval_minutes`).

This alignment is required by the scheduled Oddspapi Fixture Discovery run. That job fetches fixtures for a UTC date and maps each fixture to a canonical event that must already exist, either through its SofaScore source ID or through candidate matching against persisted events. The `anticipada` pass therefore persists events for the same UTC date before Fixture Discovery runs at 17:47. Maintain that date alignment when changing configured opening hours.

For example, the 2026-10-05 17:07 Mexico City pass targets 2026-10-06 UTC. Retries at 23:48, after local midnight and before 08:07 still target **2026-10-06**, never 2026-10-07. The next morning's 08:07 `actualizacion` pass independently targets 2026-10-06. Both passes remain retryable until the end of their target UTC day; past dates are excluded from automatic recovery. The default future-event admission still excludes events that have started or are less than ten minutes away.

`DailyDiscoveryLog.run_slot` stores the pass name in the existing `(date, run_slot, sport)` key. Migration `20261007_01` renames `next_utc_day` to `anticipada` and `current_utc_day` to `actualizacion`; it preserves dates actually queried, statuses, attempts and timestamps. Previously queried future dates are not rewritten retrospectively.

After SofaScore, the runtime retries due Fixture Discovery occurrences using their original scheduled dates. It reuses Oddspapi's existing durable run marker: success is skipped unless reconciliation is enabled and a relevant SofaScore sport has completed after that success. `ODDSPAPI.reconciliation_enabled` defaults to `False`, keeping successful fixture runs completed even after newer SofaScore work; set it to `True` to enable reconciliation after recovered ingestion or the morning update without replaying an unchanged successful target every 30 minutes. Failed, missing and interrupted runs remain retryable regardless of this flag. Existing mappings are reused by the batch resolver. No per-fixture retry queue is added. Failed or missing fixture runs are also retried until the target UTC day ends; startup alone marks abandoned running markers as interrupted.

Discard-memory cleanup runs first on **every heartbeat**, even when every sport is already completed. Its existing enabled toggle and three-day retention remain in `modules/events/discards/settings.py` / Config. There is no separate timed cleanup job.

The heartbeat cleans old progress rows, initializes missing `(date, run_slot, sport)` rows, reads unfinished sports and coordinates discovery. A completed sport is not replayed. A truncated response, failed write or failed odds response leaves that sport retryable. Valid empty collections can complete it. PostgreSQL/session errors propagate; they are not interpreted as an empty run. Progress is per sport, not per event, and does not provide a distributed lease for multiple application instances.

## Bounded ingestion

`event_source.py` streams admission results from scheduled-tournament pages and tournament responses. Shared admission in `modules/jobs/discovery/filters.py` checks supported sports, optional tracked competition scope, explicit category/competition/sport exclusions, participant rankings and kickoff time before classifying the round. Tournament exclusions run before requesting their event lists. An accepted result holds a reference to the original JSON and the resolved round; it does not copy the payload or retain the full sport calendar. Bounded batches pass that round explicitly to the full normalizer. Daily persistence rechecks only kickoff time, because it can change eligibility while a batch fills, and retains the existing batched discard-memory lookup. By default only events at least ten minutes before kickoff are admitted. Set `SOFASCORE.filters.future_only=False` in `infrastructure/settings/discovery.py` to admit past events; all other switches remain independent.

`infrastructure/network/json_document.py` owns the shared disk-backed document and bounded incremental parser. SofaScore's `open_scheduled_tournaments`, `open_scheduled_events` and `open_scheduled_odds` methods describe the requested endpoints; its `download_json` adapter writes through libcurl's callback using the same authentication and retries as ordinary JSON requests. Parsing one member at a time bounds response bytes, individual elements/tokens and nesting depth, including ignored fields. Exhausting the iterator validates the complete document. It never retains a full sport payload in `Response.content`, `all_events` or a Python odds dictionary. See [shared JSON documents](../providers/http-json-documents.md).

A tournament listed in the calendar can return HTTP 404 for its scheduled-events
endpoint. Daily skips that tournament for the requested date, logs its ID and
increments `tournament_schedule_not_found`, preserving the pending batch and
continuing with other tournaments. This handling applies only to tournament
scheduled-events 404 responses. Calendar-page failures, malformed documents,
rate limits, connection errors and server failures still leave the sport
retryable.

`pipeline.py` groups events with `shared/batching.chunks`. The existing identity/discard-aware event batch writer performs persistence; `modules/jobs/discovery/admitted_events.py`, shared with the [tracked competition jobs](discovery-tracked-competitions.md), owns normalization and confirmed-write counters; the incremental source owns sport and competition filtering. There is no second event upsert implementation.

Confirmed canonical IDs, source associations, final kickoff/sport metadata and tournament deduplication live in a temporary SQLite store with a bounded page cache. It accepts multiple source IDs for one canonical event. Calendar counts use SQL grouping and only confirmed writes. The store is closed at the end of the run. Startup removes abandoned discovery directories older than 24 hours only after acquiring their OS ownership lock; active runs are preserved.

After event batches commit, a second streamed pass reads the sport's odds. Each small group looks up run membership and checks current canonical identity and the configured admission policy in one short database read. The temporal toggle and margin also apply to this odds pass. Odds ingestion failures remain visible in the sport's retry state.

No HTTP call runs inside an event write transaction. A failed run can retain earlier committed batches; retry repeats that sport and safely updates existing events. Operation counters count writes; the calendar summary counts unique canonical events and cannot be added across runs to establish daily uniqueness.

The final daily summary separates `events_failed` (individual event persistence failures)
from `sports_failed` (sports left incomplete by an event failure or an exception during
calendar/odds processing). A truncated calendar can therefore report `events_failed=0`
and `sports_failed=1`: committed events remain valid, but the sport still needs a retry.

SofaScore transport timeouts use the HTTP client's existing `Config.MAX_RETRIES` attempt limit. Retry waits are interruptible and use the same capped exponential delay as server-error retries. Each streamed attempt resets the temporary response file before downloading again. Exhausted requests leave the sport failed and eligible for a later heartbeat; they do not discard already committed batches. The execution deadline and shutdown checks still limit requests and waits.

## Execution and configuration

Daily, other discoveries, midnight and reporting execute serially on the maintenance channel. Pre-start and T−1 have their own channels. Cooperative cancellation/available-memory checks occur at unit boundaries; a deferred heartbeat reconstructs pending passes with the same original target dates.

Configure execution limits directly in `infrastructure/settings/job_execution.py`; there are no environment overrides. `event_read_batch_size` controls pipeline groups, `event_write_batch_size` controls database write chunks, `response_max_bytes` / `json_item_max_bytes` / `json_max_depth` control transport/parser limits and `temporary_cache_kib` controls SQLite's cache. Restart after editing. The default group/write size is 100, nesting depth is 128 and the cache is 2 MiB.

Configure discovery policy, schedules and provider-specific defaults directly in
`infrastructure/settings/discovery.py`. `SOFASCORE` and `ODDSPAPI` own separate
`DiscoveryFilters` instances. Each offers `future_only`, `tracked_competitions_only`,
`exclude_sports`, `exclude_categories` and `exclude_competitions` switches.
Category pairs use canonical sport IDs and exact SofaScore category names;
competition exclusions use SofaScore `uniqueTournament` IDs, including when
checking canonical events for OddsPapi. Credentials and transport settings stay
in `.env`; `SUPPORTED_SPORTS` remains a shared application constraint.
`has_odds=false` and `NULL` are not admission filters. See the
[investigation and plan](../analysis/discovery-filter-plan.md) for evidence and
the estimated scope of the initial exclusions. Existing history is retained.

SofaScore discovery also enables `SOFASCORE.round_filter_enabled=True`:
`SofascoreDiscoverySettings.allowed_rounds` defaults to
`frozenset({"regular-season"})`, while the active runtime `SOFASCORE` instance
configures `frozenset({"regular-season", "knockouts/playoffs"})`. The shared
raw-event gate classifies only the round using the pure helpers in
`modules/sofascore/event_metadata.py`, after the cheaper filters and before
normalizing participants or persisting events, mappings or odds. Daily, dropping
and secondary discovery carry that resolved value into `event_normalizer.py`,
which does not classify it again. High-value streak groups use the same feed
extraction once, rather than filtering and extracting twice. Normalized secondary
batches are rechecked at the discovery persistence boundary using their explicit
round value. Standalone full normalization still resolves the round itself when
no precalculated value was supplied. No extra database queries or provider
requests are needed. OddsPapi admission is unaffected.

Raw round classification reads structured tournament and season metadata from
the provider. It no longer accepts canonical event envelopes or falls back to
the old concatenated competition text. Admission reads the explicit round when
revalidating an already normalized event; it does not invoke the raw classifier.

The allowlist compares trimmed, case-insensitive names and treats underscores as
hyphens: `regular-season` matches the existing internal `regular_season` value.
Known phases such as `friendly`, `qualification`, `pre-season` (normalized from
`pre_season`), `relegation/promotion` and `knockouts/playoffs` require explicit
inclusion.
Unrecognized `roundInfo.slug` values retain the normalizer's existing raw
fallback and must also appear in the allowlist. For example, use
`frozenset({"regular-season", "knockouts/playoffs", "custom-stage"})` to allow
those three values. An empty set rejects all rounds; set the switch to `False`
to disable round filtering instead.

The existing classifier infers `regular_season` when round metadata is missing
and no competition keywords identify another phase. An explicit unknown round
in an already normalized payload is rejected. NBA Cup classification follows
the existing persistence rule. The rejection reason is `round_not_allowed`;
source-level counts appear in `Daily source ... counts`. No historical events
are deleted, and existing persistence rules can preserve an older stored round
when updating an admitted event. Restart after changing the configuration.

The optional SofaScore tennis ranking filter is configured on `SOFASCORE`:
`tennis_ranking_filter_enabled=True` and `tennis_ranking_cutoff=120` in the current
runtime configuration. The settings constructor defaults to a disabled filter
(`False`), with cutoff 120. When enabled, it rejects a tennis event (singles or
doubles) when either participant's known ranking is **greater than or equal to**
the cutoff. A numerically higher ranking means a worse position; rank 120 is
rejected at cutoff 120, while rank 119 is eligible.
Each participant's `playerTeamInfo.currentRanking` takes precedence over the
top-level `ranking`, which is used when the current ranking is absent or invalid.
Only positive rankings are considered known. A missing ranking does not reject
an event, but one known ranking at or above the cutoff suffices even when the
other is missing. This switch is independent of `future_only`.

The shared raw-event gate applies this filter before normalization in daily,
dropping and secondary discovery, including nearest team events. Rejections use
the log reason `tennis_ranking_excluded`. It uses rankings already present on
`homeTeam` / `awayTeam`, without extra provider requests or rank persistence.
Normalized events no longer contain these fields, so ranking admission belongs
at the raw source boundary. This optional filter does not affect OddsPapi fixture
admission or delete existing events or mappings. Restart after editing settings.

Each `Daily discovery batch` reports raw events received, admitted events,
filter rejections with their reasons, inserted/updated/persisted events, failures
and `events_blocked_by_discard_memory`. The source counts cover the input consumed
while forming that batch of up to 100 admitted events. `process_rss_mb` samples
resident memory for the entire Python process at the batch boundary; it does not
measure PostgreSQL, the VM or the host's total memory. These counters and samples
do not change the batch size or add database queries. A trailing `phase=admission` record captures
rejected input that does not form another write batch, including all-rejected
runs. An interruption with admitted events not included in a completed write
result reports `phase=incomplete` and `events_unprocessed`; their final database
state cannot be inferred from those counters alone.

The final audit covers all sports, even on interruption. `events_filtered` (the
total rejected at the source and before writes), `events_filtered_at_source`,
`events_filtered_before_write`, `source_filter_reasons`, `write_filter_reasons`,
combined `event_filter_reasons`, `events_blocked_by_discard_memory`,
`tournaments_filtered`, `tournament_filter_reasons` and
`tournament_skip_reasons` appear in `Daily discovery batch` logs and the
returned `stats` dict. In the final log audit, `log_daily_filter_summary` emits
`Discovery filters` stage tables (`stage=source`, `stage=before_write`,
`stage=calendar`), followed by the compact `Daily discovery summary`
(`filtered=...`, `discard_memory=...`, `skip_reasons=...`). Discard-memory
blocks remain separate from filter rejections, replacing the ambiguous
`events_discarded` label; the generic writer likewise logs
`blocked_by_discard_memory`. `tournaments_filtered` and
`tournament_filter_reasons` count calendar entries, not events; duplicates,
missing IDs, empty schedules and HTTP 404s appear in `tournament_skip_reasons`.
The source also emits its per-sport counts. Counters retain only reason totals,
not event IDs or payloads. The calendar audit remains a separate count of
successfully persisted unique identities.

Rejections are not persistence failures and do not keep an otherwise successful
sport retrying. Existing completed progress rows remain completed after a policy
change; rerunning a date/slot requires the usual operational replay procedure.

Direct `discover_events_for_date(date, sports, run_slot)` requires an explicit valid slot and initialized progress rows. It does not perform the heartbeat's cleanup/selection. `python main.py daily-discovery` invokes the heartbeat.

Event writes invalidate reporting in their own transaction. Daily does not synchronously refresh views. The independent `view_refresh` job checks durable pending generations every 15 minutes, including after a process restart, with a minimum of three hours between successful refreshes per view; see [results collection](results-collection.md).
