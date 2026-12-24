
# Database diagnostics queries

This document groups useful Postgres queries for diagnosing issues around event coverage, mapping, market data, odds, and snapshots. Update filters such as `competition`, `event_id`, `competition_id`, or source names before running them in production.

## 1. Event coverage and competition diagnostics

### Round distribution for a competition

```sql
SELECT
    COALESCE(round, 'NULL / Unspecified') AS round,
    COUNT(*) AS total_events,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct_of_total
FROM events
WHERE competition = 'LaLiga' -- change or remove as needed
GROUP BY round
ORDER BY total_events DESC;
```

Use this to check if a competition is skewed toward a specific round or if rounds are missing or inconsistent.

### Events with and without results by day

```sql
SELECT
    e.starts_at::date AS event_date,
    COUNT(*) AS total_events,
    COUNT(*) FILTER (WHERE r.event_id IS NOT NULL) AS with_results,
    COUNT(*) FILTER (WHERE r.event_id IS NULL) AS without_results
FROM events e
LEFT JOIN results r
    ON r.event_id = e.id
GROUP BY e.starts_at::date
ORDER BY event_date DESC;
```

Useful for spotting gaps in result ingestion or delayed processing windows.

### Tracked mappings from oddspapi

```sql
SELECT
    esm.source_event_id AS oddspapi_fixture_id,
    e.id AS event_id,
    e.starts_at,
    e.sport,
    e.competition,
    e.home_team,
    e.away_team,
    e.competition_id,
    e.season_id
FROM public.events e
LEFT JOIN event_source_mappings esm
    ON e.id = esm.event_id
WHERE esm.source = 'oddspapi'
  AND e.competition_id IN (
      176,  -- NBA
      174,  -- CBA
      429,  -- Euroleague
      129,  -- MLB
      318,  -- Brasileirao Serie A
      167,  -- LaLiga
      88,   -- Serie A
      168,  -- Premier League
      50,   -- Saudi Pro League
      171,  -- Bundesliga
      172,  -- Ligue 1
      2192, -- Liga MX Clausura
      328,  -- Liga MX Apertura
      261,  -- Liga Portugal
      76,   -- MLS
      310,  -- Liga profesional de futbol argentino Clausura
      2476, -- Liga profesional de futbol argentino Apertura
      317,  -- Eredivisie
      -- Turned off in modules/competition/tracked_competitions.py:
      -- 180,  -- SHL
      -- 5196, -- NHL
      -- 554,  -- AHL
      5153  -- NFL
  )
ORDER BY e.starts_at DESC;
```

This helps verify that tracked competitions are mapped correctly to the source provider. Note that the local integer `competition_id` values above are environment-specific snapshots; verify them against your target database's `competitions` table and `modules/competition/tracked_competitions.py`.

### Sources per event id or source event id

```sql
SELECT
	esm.source,
	e.discovery_source,
	esm.source_event_id,
	esm.has_odds,
    e.id AS event_id,
    e.starts_at,
    e.competition,
	e.round,
    e.home_team,
    e.home_participant_id,
    e.away_team,
    e.away_participant_id,
    e.sport,
    e.competition_id,
    e.season_id
FROM events e
LEFT JOIN event_source_mappings esm
    ON e.id = esm.event_id
WHERE esm.source_event_id in ('15664537','16416317','16665376') or e.id in (481006)
ORDER BY e.starts_at DESC
```

This is a fast way to find untracked or orphaned events.

## 2. Markets and odds diagnostics

### Event count with and without markets for sources 'sofascore', 'oddspapi'

```sql
WITH event_market_sources AS (
    SELECT
        e.id AS event_id,
        e.starts_at::date AS event_date,

        COUNT(m.market_id) > 0 AS has_any_market,

        COALESCE(
            BOOL_OR(mcq.source = 'sofascore'),
            FALSE
        ) AS has_sofascore,

        COALESCE(
            BOOL_OR(mcq.source = 'oddspapi'),
            FALSE
        ) AS has_oddspapi

    FROM events e

    LEFT JOIN markets m
        ON m.event_id = e.id

    LEFT JOIN market_choices mc
        ON mc.market_id = m.market_id

    LEFT JOIN market_choice_quotes mcq
        ON mcq.choice_id = mc.choice_id

    GROUP BY
        e.id,
        e.starts_at::date
)

SELECT
    event_date,

    COUNT(*) AS total_events,

    COUNT(*) FILTER (
        WHERE has_sofascore
    ) AS events_with_sofascore_markets,

    COUNT(*) FILTER (
        WHERE has_oddspapi
    ) AS events_with_oddspapi_markets,

    COUNT(*) FILTER (
        WHERE has_sofascore
          AND has_oddspapi
    ) AS events_with_both,

    COUNT(*) FILTER (
        WHERE NOT has_any_market
    ) AS events_with_no_markets

FROM event_market_sources

GROUP BY event_date
ORDER BY event_date DESC;
```

### Events without markets for a date

```sql
SELECT
	c.competition_id,
	c.source_unique_tournament_id,
	c.display_name,
	c.category_name,
    e.*
FROM events e
LEFT JOIN competitions c on e.competition_id = c.competition_id
WHERE e.starts_at::date = DATE '2026-10-22'
  AND NOT EXISTS (
      SELECT 1
      FROM markets m
      WHERE m.event_id = e.id
  )
ORDER BY c.category_name, starts_at desc
```

### Competitions with most events with markets
```sql
SELECT
    c.competition_id,
    c.source_unique_tournament_id,
    c.canonical_name AS competition,
    c.display_name AS name2,
    c.category_name,
    e.sport,

    COUNT(*) AS total_events,

    /* EVENTS WITH MARKETS */
    COUNT(*) FILTER (
        WHERE EXISTS (
            SELECT 1
            FROM markets m
            WHERE m.event_id = e.id
        )
    ) AS events_with_markets,

    /* EVENTS WITHOUT MARKETS */
    COUNT(*) FILTER (
        WHERE NOT EXISTS (
            SELECT 1
            FROM markets m
            WHERE m.event_id = e.id
        )
    ) AS events_without_markets,

    /* % WITH MARKETS */
    ROUND(
        100.0 *
        COUNT(*) FILTER (
            WHERE EXISTS (
                SELECT 1
                FROM markets m
                WHERE m.event_id = e.id
            )
        )
        / NULLIF(COUNT(*), 0),
        2
    ) AS pct_with_markets,

    /* =========================
       ODDSPAPI
       ========================= */

    COUNT(*) FILTER (
        WHERE EXISTS (
            SELECT 1
            FROM event_source_mappings esm
            WHERE esm.event_id = e.id
              AND esm.source = 'oddspapi'
              AND esm.has_odds = TRUE
        )
    ) AS oddspapi_has_odds_true,

    COUNT(*) FILTER (
        WHERE EXISTS (
            SELECT 1
            FROM event_source_mappings esm
            WHERE esm.event_id = e.id
              AND esm.source = 'oddspapi'
              AND esm.has_odds IS NULL
        )
    ) AS oddspapi_has_odds_unknown,

    COUNT(*) FILTER (
        WHERE NOT EXISTS (
            SELECT 1
            FROM event_source_mappings esm
            WHERE esm.event_id = e.id
              AND esm.source = 'oddspapi'
        )
    ) AS oddspapi_no_mapping,

    /* =========================
       SOFASCORE
       ========================= */

    COUNT(*) FILTER (
        WHERE EXISTS (
            SELECT 1
            FROM event_source_mappings esm
            WHERE esm.event_id = e.id
              AND esm.source = 'sofascore'
              AND esm.has_odds = TRUE
        )
    ) AS sofascore_has_odds_true,

    COUNT(*) FILTER (
        WHERE EXISTS (
            SELECT 1
            FROM event_source_mappings esm
            WHERE esm.event_id = e.id
              AND esm.source = 'sofascore'
              AND esm.has_odds IS NULL
        )
    ) AS sofascore_has_odds_unknown

FROM events e

JOIN competitions c
    ON c.competition_id = e.competition_id

WHERE e.sport = 'Football'

GROUP BY
    c.competition_id,
    c.source_unique_tournament_id,
    c.canonical_name,
    c.display_name,
    c.category_name,
    e.sport

HAVING COUNT(*) FILTER (
    WHERE EXISTS (
        SELECT 1
        FROM markets m
        WHERE m.event_id = e.id
    )
) > 0

ORDER BY
    events_with_markets DESC,
    pct_with_markets DESC;
```

### Competitions with most events without markets
```sql
SELECT
    c.competition_id,
    c.source_unique_tournament_id,
    c.canonical_name AS competition,
    c.display_name AS name2,
    c.category_name,
    e.sport,

    COUNT(*) AS total_events,

    /* MARKETS */
    COUNT(*) FILTER (
        WHERE EXISTS (
            SELECT 1
            FROM markets m
            WHERE m.event_id = e.id
        )
    ) AS events_with_markets,

    COUNT(*) FILTER (
        WHERE NOT EXISTS (
            SELECT 1
            FROM markets m
            WHERE m.event_id = e.id
        )
    ) AS events_without_markets,

    ROUND(
        100.0 * COUNT(*) FILTER (
            WHERE EXISTS (
                SELECT 1
                FROM markets m
                WHERE m.event_id = e.id
            )
        ) / NULLIF(COUNT(*), 0),
        2
    ) AS pct_with_markets,

    /* ODDSPAPI */
    COUNT(*) FILTER (
        WHERE EXISTS (
            SELECT 1
            FROM event_source_mappings esm
            WHERE esm.event_id = e.id
              AND esm.source = 'oddspapi'
              AND esm.has_odds = TRUE
        )
    ) AS oddspapi_has_odds_true,

    COUNT(*) FILTER (
        WHERE EXISTS (
            SELECT 1
            FROM event_source_mappings esm
            WHERE esm.event_id = e.id
              AND esm.source = 'oddspapi'
              AND esm.has_odds IS NULL
        )
    ) AS oddspapi_has_odds_unknown,

    COUNT(*) FILTER (
        WHERE EXISTS (
            SELECT 1
            FROM event_source_mappings esm
            WHERE esm.event_id = e.id
              AND esm.source = 'oddspapi'
              AND esm.has_odds = FALSE
        )
    ) AS oddspapi_has_odds_false,

    COUNT(*) FILTER (
        WHERE NOT EXISTS (
            SELECT 1
            FROM event_source_mappings esm
            WHERE esm.event_id = e.id
              AND esm.source = 'oddspapi'
        )
    ) AS oddspapi_no_mapping,

    /* SOFASCORE */
    COUNT(*) FILTER (
        WHERE EXISTS (
            SELECT 1
            FROM event_source_mappings esm
            WHERE esm.event_id = e.id
              AND esm.source = 'sofascore'
              AND esm.has_odds = TRUE
        )
    ) AS sofascore_has_odds_true,

    COUNT(*) FILTER (
        WHERE EXISTS (
            SELECT 1
            FROM event_source_mappings esm
            WHERE esm.event_id = e.id
              AND esm.source = 'sofascore'
              AND esm.has_odds IS NULL
        )
    ) AS sofascore_has_odds_unknown,

    COUNT(*) FILTER (
        WHERE NOT EXISTS (
            SELECT 1
            FROM event_source_mappings esm
            WHERE esm.event_id = e.id
              AND esm.source = 'sofascore'
        )
    ) AS sofascore_no_mapping

FROM events e

JOIN competitions c
    ON c.competition_id = e.competition_id

WHERE e.sport = 'Football'

GROUP BY
    c.competition_id,
    c.source_unique_tournament_id,
    c.canonical_name,
    c.display_name,
    c.category_name,
    e.sport

HAVING COUNT(*) FILTER (
    WHERE NOT EXISTS (
        SELECT 1
        FROM markets m
        WHERE m.event_id = e.id
    )
) > 0

ORDER BY
    events_without_markets DESC,
    pct_with_markets ASC;
```


### Markets per canonical event

```sql
SELECT
    m.market_type_id,
    cmt.canonical_market_name AS market_type,
    m.line_value AS line,
    b.name AS bookie,
    m.market_id,
    e.id AS event_id,
    e.starts_at,
    e.home_team || ' vs ' || e.away_team AS matchup,
    m.is_live,
    mc.choice_name AS choice,
    mcq.quote_id,
    mcq.source,
    mcq.source_market_id,
    mcq.source_outcome_id,
    mcq.exchange_side,
    mcq.exchange_level,
    mcq.main_line,
	mcq.historical_reference,
    mcq.initial_odds,
    mcq.initial_captured_at,
    mcq.current_odds,
    mcs.source_collected_at AS source_updated_at,
    mcq.current_updated_at,
    mcq.movement
FROM events e
JOIN markets m
    ON m.event_id = e.id
JOIN canonical_market_types cmt
    ON cmt.market_type_id = m.market_type_id
JOIN bookies b
    ON b.bookie_id = m.bookie_id
JOIN market_choices mc
    ON mc.market_id = m.market_id
LEFT JOIN market_choice_quotes mcq
    ON mcq.choice_id = mc.choice_id
LEFT JOIN LATERAL (
    SELECT source_collected_at
    FROM market_choice_snapshots
    WHERE quote_id = mcq.quote_id
    ORDER BY collected_at DESC, snapshot_id DESC
    LIMIT 1
) mcs ON TRUE
WHERE e.id = 527214 -- replace with the event id under investigation
ORDER BY
    bookie,
    m.market_type_id ASC,
    m.line_value ASC NULLS FIRST,
    m.market_id ASC,
    mc.choice_id ASC,
    mcq.exchange_level ASC,
    mcq.source ASC;
```

This query reveals which markets, bookmakers, and outcomes are attached to a canonical event.

### Markets without quotes or choice records

```sql
SELECT
    m.market_id,
    m.event_id,
    e.starts_at,
    m.market_type_id,
    m.line_value,
    b.name AS bookie,
    mc.choice_id,
    mc.choice_name
FROM markets m
LEFT JOIN market_choices mc
    ON mc.market_id = m.market_id
LEFT JOIN market_choice_quotes mcq
    ON mcq.choice_id = mc.choice_id
JOIN events e
    ON e.id = m.event_id
JOIN bookies b
    ON b.bookie_id = m.bookie_id
WHERE mc.choice_id IS NULL
   OR mcq.quote_id IS NULL
ORDER BY e.starts_at DESC, m.market_id;
```

Useful for finding incomplete or broken market ingestion paths.

### Current odds movement by market

```sql
SELECT
    e.id AS event_id,
    e.starts_at,
    e.home_team,
    e.away_team,
    m.market_id,
    cmt.canonical_market_name AS market_type,
    m.line_value AS line,
    b.name AS bookie,
    mc.choice_name AS choice,
    mcq.current_odds,
    mcq.movement,
    mcq.current_updated_at,
    mcq.source
FROM events e
JOIN markets m
    ON m.event_id = e.id
JOIN canonical_market_types cmt
    ON cmt.market_type_id = m.market_type_id
JOIN bookies b
    ON b.bookie_id = m.bookie_id
JOIN market_choices mc
    ON mc.market_id = m.market_id
JOIN market_choice_quotes mcq
    ON mcq.choice_id = mc.choice_id
WHERE e.starts_at > NOW() - INTERVAL '7 days'
ORDER BY mcq.current_updated_at DESC NULLS LAST
LIMIT 200;
```

This is helpful when checking whether odds are updating as expected and whether movement is being recorded.

## 3. Snapshot and time-series checks

### Snapshots per canonical event id

```sql
SELECT
    m.market_type_id,
    cmt.canonical_market_name AS market_type,
    m.line_value AS line,
    b.name AS bookie,
    mc.choice_name AS choice,
    COUNT(mcs.snapshot_id) OVER (PARTITION BY mc.choice_id) AS total_snapshots_for_choice,
    e.starts_at,
    mcs.collected_at AS snapshot_collected_time,
    mcs.source_collected_at AS provider_collected_time,
    ROUND((EXTRACT(EPOCH FROM (e.starts_at - mcs.collected_at)) / 60.0)::numeric, 1) AS minutes_before_start,
    (e.starts_at - mcs.collected_at) AS time_before_start,
    mcq.source,
    mcq.exchange_side,
    mcq.source_outcome_id,
    mcs.odds_value,
    mcs.exchange_size,
    mcs.source_limit,
    mcs.snapshot_id,
    m.market_id
FROM events e
JOIN markets m
    ON m.event_id = e.id
JOIN canonical_market_types cmt
    ON cmt.market_type_id = m.market_type_id
JOIN bookies b
    ON b.bookie_id = m.bookie_id
JOIN market_choices mc
    ON mc.market_id = m.market_id
JOIN market_choice_quotes mcq
    ON mcq.choice_id = mc.choice_id
JOIN market_choice_snapshots mcs
    ON mcs.quote_id = mcq.quote_id
WHERE e.id = 115980 -- replace with the event id under investigation
ORDER BY
    m.market_type_id ASC,
    m.line_value ASC NULLS FIRST,
    m.market_id ASC,
    mc.choice_id ASC,
    mcs.collected_at ASC;
```

Each returned row is one persisted snapshot; `total_snapshots_for_choice` counts all snapshot rows for that choice across its quotes. The query does not select only the initial or current snapshot. If only those appear, those may be the only snapshots persisted for that choice: dynamic `momentQuote` snapshots are recorded only when the configured change detection selects them.

### Stale or delayed snapshots

```sql
SELECT
    e.id AS event_id,
    e.starts_at,
    e.home_team,
    e.away_team,
    m.market_id,
    cmt.canonical_market_name AS market_type,
    b.name AS bookie,
    MAX(mcs.collected_at) AS latest_snapshot_at,
    NOW() - MAX(mcs.collected_at) AS time_since_last_snapshot
FROM events e
JOIN markets m
    ON m.event_id = e.id
JOIN canonical_market_types cmt
    ON cmt.market_type_id = m.market_type_id
JOIN bookies b
    ON b.bookie_id = m.bookie_id
JOIN market_choices mc
    ON mc.market_id = m.market_id
JOIN market_choice_quotes mcq
    ON mcq.choice_id = mc.choice_id
JOIN market_choice_snapshots mcs
    ON mcs.quote_id = mcq.quote_id
WHERE e.starts_at > NOW() - INTERVAL '24 hours'
GROUP BY
    e.id, e.starts_at, e.home_team, e.away_team,
    m.market_id, cmt.canonical_market_name, b.name
HAVING MAX(mcs.collected_at) < NOW() - INTERVAL '15 minutes'
ORDER BY time_since_last_snapshot DESC;
```

Use this to find markets that have stopped receiving updates unexpectedly.

## 4. Data quality and anomaly checks

### Duplicate source mappings

```sql
SELECT
    esm.source,
    esm.source_event_id,
    COUNT(*) AS duplicate_count,
    array_agg(esm.event_id ORDER BY esm.event_id) AS event_ids
FROM event_source_mappings esm
GROUP BY esm.source, esm.source_event_id
HAVING COUNT(*) > 1
ORDER BY duplicate_count DESC, esm.source_event_id;
```

This is the quickest way to catch duplicate external-to-internal mappings.

### Potential orphaned quote/snapshot records

```sql
SELECT
    mcq.quote_id,
    mcq.choice_id,
    mcq.source,
    COUNT(mcs.snapshot_id) AS snapshot_count
FROM market_choice_quotes mcq
LEFT JOIN market_choice_snapshots mcs
    ON mcs.quote_id = mcq.quote_id
LEFT JOIN market_choices mc
    ON mc.choice_id = mcq.choice_id
WHERE mc.choice_id IS NULL
GROUP BY mcq.quote_id, mcq.choice_id, mcq.source
ORDER BY snapshot_count DESC, mcq.quote_id;
```

Helps locate quotes that are no longer attached to valid choices or are missing stable lineage.

## 5. Discipline Incidencies

### Competitions ranked by total disciplinary incidents

```sql
SELECT
    c.competition_id,
    c.display_name AS competition,
    e.sport,
    COUNT(DISTINCT di.id) AS total_incidencias,
    COUNT(DISTINCT e.id) AS partidos_con_incidencias,
    COUNT(DISTINCT di.id) FILTER (WHERE di.type = 'yellow_card') AS amarillas,
    COUNT(DISTINCT di.id) FILTER (WHERE di.type = 'red_card') AS rojas,
    COUNT(DISTINCT di.id) FILTER (WHERE di.type = 'ejection') AS expulsiones,
    COUNT(DISTINCT di.id) FILTER (WHERE di.type = 'foul_out') AS faltas_eliminatorias
FROM competitions c
JOIN events e
    ON e.competition_id = c.competition_id
JOIN event_source_mappings esm
    ON esm.event_id = e.id
   AND esm.source = 'sofascore'
JOIN disciplinary_incidents di
    ON di.event_source_mapping_id = esm.mapping_id
GROUP BY c.competition_id, c.display_name, e.sport
ORDER BY total_incidencias DESC, competition ASC;
```

Ranks competitions by the number of individual incident records. Only
competitions with at least one stored incident are returned; each incident and
event is counted once.

### Seasons ranked by total disciplinary incidents

```sql
SELECT
    s.id AS season_id,
    s.name AS season,
    s.sport,
    COUNT(DISTINCT di.id) AS total_incidencias,
    COUNT(DISTINCT e.id) AS partidos_con_incidencias,
    COUNT(DISTINCT di.id) FILTER (WHERE di.type = 'yellow_card') AS amarillas,
    COUNT(DISTINCT di.id) FILTER (WHERE di.type = 'red_card') AS rojas,
    COUNT(DISTINCT di.id) FILTER (WHERE di.type = 'ejection') AS expulsiones,
    COUNT(DISTINCT di.id) FILTER (WHERE di.type = 'foul_out') AS faltas_eliminatorias
FROM seasons s
JOIN events e
    ON e.season_id = s.id
JOIN event_source_mappings esm
    ON esm.event_id = e.id
   AND esm.source = 'sofascore'
JOIN disciplinary_incidents di
    ON di.event_source_mapping_id = esm.mapping_id
GROUP BY s.id, s.name, s.sport
ORDER BY total_incidencias DESC, season ASC;
```

Ranks seasons by the number of individual incident records. Only seasons with
at least one stored incident are returned; each incident and event is counted
once.

### Total yellow, red and total cards for a football season
```sql
SELECT
    e.id AS event_id,
    e.starts_at,
    e.home_team,
    e.away_team,
    COUNT(DISTINCT di.id) FILTER (
        WHERE di.type = 'yellow_card'
    ) AS amarillas,
    COUNT(DISTINCT di.id) FILTER (
        WHERE di.type = 'red_card'
    ) AS rojas_directas,
    COUNT(DISTINCT di.id) FILTER (
        WHERE di.type = 'red_card_second_yellow'
    ) AS expulsiones_por_doble_amarilla,
    COUNT(DISTINCT di.id) FILTER (
        WHERE di.type IN (
            'yellow_card',
            'red_card',
            'red_card_second_yellow'
        )
    ) AS total_tarjetas,
    COUNT(DISTINCT di.id) FILTER (
        WHERE di.type IN ('red_card', 'red_card_second_yellow')
    ) AS expulsiones_totales
FROM events e
LEFT JOIN event_source_mappings esm
    ON esm.event_id = e.id
   AND esm.source = 'sofascore'
LEFT JOIN disciplinary_incidents di
    ON di.event_source_mapping_id = esm.mapping_id
WHERE e.season_id = 97268
GROUP BY e.id, e.starts_at, e.home_team, e.away_team
ORDER BY e.starts_at DESC;
```

## Quick notes

- Replace hard-coded ids (`event_id`, `competition_id`) with the actual values you are investigating.
- Use `WHERE` filters early to reduce query costs when scanning large tables.
- For time-series checks, compare `collected_at`, `current_updated_at`, and `source_collected_at` together to identify delayed or partial ingestion.
- If you are debugging a specific source, add `mcq.source = '...'` or a `bookie_id` filter to narrow the result set.
