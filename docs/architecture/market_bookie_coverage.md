# Cobertura por bookie en P2 y P3

## Comportamiento

La cobertura de mercado es independiente del éxito analítico para cada bookmaker
configurado (`pinnacle` `302`, `bet365` `3`, `betfair` `4`). La falta de
cobertura, un precio inválido (`INVALID`) o una ambigüedad de fuente sobre el
mismo contrato (`AMBIGUOUS`) en una casa no invalidan las lecturas válidas de
las demás. No se completan contratos mezclando casas, líneas, proveedores,
periodos ni minutos diferentes (incluyendo los lados BACK y LAY de Betfair en
periodos distintos).

Un solo bookmaker completo basta para producir señales `COMPUTED` y estado
`ACTIVE` sin exigir contrapartes:

| Pilar | `pillar_id` | Familias soportadas | Periodos soportados |
| --- | --- | --- | --- |
| P2 Side | `pillar_2_side_market` | `1X2`, `Home/Away`, `Asian Handicap`, `Handicap` | `Full Time Including Overtime`, `Full Time`, `1st Half`, `1st to 5th Inning` |
| P3 Totals | `pillar_3_totals_market_context` | `Over/Under` | `Full Time Including Overtime`, `Full Time`, `1st Half` |

Las lecturas de `Full Time` / `Full Time Including Overtime` y `1st Half` (o
`1st to 5th Inning`) permanecen independientes cuando provienen de bookmakers
distintos. Una lectura individual no equivale a consenso: si falta una
contraparte comparable del mismo periodo o contrato, la relación, el gap o el
representante entre contrapartes queda `null` (por ejemplo `FT_1H` o
`BACK_LAY_RELATION` / `REPRESENTATIVE.EDGE`), sin inventar promedios ni
sustituir por cero.

## Estados y contrato de salida (esquema v5)

El contrato versionado vive en `modules/pillars/evaluation_contracts.py`
(`PAYLOAD_SCHEMA_VERSION = 5`, `POLICY_VERSION = "market-evaluation-v3-source-reconstruction"`).

- **Estado del pilar (`EvaluationResult.status`):**
  - `ACTIVE`: existe al menos una señal `COMPUTED`.
  - `INSUFFICIENT_DATA`: no hay señales `COMPUTED` ni `ERROR`.
  - `ERROR`: no hay señales `COMPUTED` y al menos una señal falló con `ERROR`.
  - `SKIPPED`: el resultado fue marcado explícitamente con `skipped=True`.
- **Estado de ejecución (`execution_status`):** `COMPLETED`,
  `COMPLETED_WITH_ERRORS`, `FAILED` o `SKIPPED`.
- **Evaluación independiente por señal (`SignalResult`):** cada señal expone
  `key`, `status` (`COMPUTED`, `BLOCKED`, `ERROR`), `value`, `reason`
  (obligatorio en `BLOCKED`/`ERROR`, p. ej. `MISSING_INPUT`, `INVALID_VALUE`,
  `AMBIGUOUS_CANDIDATE`, `INCOMPATIBLE_CONTRACT`, `CALCULATION_ERROR`),
  `input_refs`, `contract_refs` y `evidence`. En P2, las ausencias de mercado
  (`MISSING_INPUT`) no se emiten como señales; se reportan en `coverage` y en
  `EXECUTIVE_SUMMARY["missing_markets"]`.
- **Celdas de cobertura (`CoverageCell` en `coverage[]`):** registran
  `key`, `bookie_id`, `family`, `period`, `status` (`COMPLETE`, `INCOMPLETE`,
  `MISSING`, `INVALID`, `AMBIGUOUS`, `EXCLUDED`, `NOT_APPLICABLE`),
  `contract_refs`, `missing`, `reason`, `line_value`, `exchange_side` y
  `observed_status`.

`EvaluationResult.to_dict()` produce la estructura común de ambos pilares:

```json
{
  "event_id": 123,
  "pillar_id": "pillar_3_totals_market_context",
  "engine_version": "p3-signal-profile-v4.2-executive-summary",
  "payload_schema_version": 5,
  "policy_version": "market-evaluation-v3-source-reconstruction",
  "target_minute": 5,
  "selected_full_time_period": "Full Time",
  "selection": {},
  "checkpoint": { "target_minute": 5 },
  "status": "ACTIVE",
  "execution_status": "COMPLETED",
  "signals": [],
  "coverage": [],
  "evidence": { "computed_signals": 1, "blocked_signals": 0 },
  "inputs": {},
  "contracts": {},
  "analysis": {},
  "diagnostics": { "signals": {}, "details": [] }
}
```

Los puntos de entrada (`calculate_pillar_2` y `calculate_pillar_3`) añaden
`INTERPRETATION` y `EXECUTIVE_SUMMARY` sobre ese diccionario. Los motores
activos emiten las versiones `p2-signal-profile-v4.2-executive-summary` y
`p3-signal-profile-v4.2-executive-summary`.

## Responsabilidades

1. `modules/jobs/pre_start_check_job/pillar_pipeline.py` construye/reutiliza
   `OddsTrajectoryContext` y selecciona el minuto objetivo.
2. `modules/pillars/market_evaluation.py` define bookmakers, `CAPABILITIES`,
   `CANONICAL_CONTRACTS`, la selección de periodo (`selected_full_time_period`),
   las vistas por contrato y la matriz de `CoverageCell`.
3. `modules/pillars/market_snapshot_extractor.py` y
   `modules/pillars/market_candidate_selection.py` leen el contexto tipado,
   validan escalares, conservan el linaje de las cotizaciones y mantienen la
   ambigüedad local al bookie y contrato.
4. `modules/pillars/profile_evaluation.py` (`evaluate_snapshot_profile` y
   `profile_signals`) evalúa de forma independiente cada scope/línea, genera
   los `SignalResult`, resuelve el motivo de bloqueo desde `coverage` y
   construye `EvaluationResult.to_dict()`.
5. `modules/pillars/evaluation_contracts.py` concentra `SignalResult`,
   `CoverageCell`, `EvaluationResult`, los tipos de interpretación y los
   helpers de proyección ejecutiva.
6. `modules/pillars/market_math.py` provee las primitivas numéricas compartidas
   (`side_edge`, `ou_edge`, `absolute_gap`, `pair_mean`, `relative_spread`).
7. `modules/pillars/pillar_2_side_market/` y
   `modules/pillars/pillar_3_totals_market_context/` mantienen sus respectivos
   `snapshot_policy.py`, `models.py`, `periods.py`, `relations.py`,
   `signal_engine.py` y `run_pillar_2.py`/`run_pillar_3.py`.
8. `modules/pillars/mining/adapters/market.py` (`MarketMiningAdapter`), junto
   con `pillar_2.py` (`P2MiningAdapter`, `pillar_id="pillar_2_side_market"`,
   `result_scope="side_market"`) y `pillar_3.py` (`P3MiningAdapter`,
   `pillar_id="pillar_3_totals_market_context"`,
   `result_scope="totals_market_context"`), transforman el resultado esquema v5
   en `PillarMiningRun` con su unidad `summary` y unidades hijas `signal`.

## Memoria, CPU y PostgreSQL

`SignalResult`, `CoverageCell`, `EvaluationResult` y las estructuras de lectura
usan `slots`. Las vistas de `market_evaluation.py` conservan referencias a las
trayectorias sin copiar ni cachear snapshots fuera de la vida útil de la
evaluación del evento.

Los pilares no añaden consultas a PostgreSQL durante el cálculo. La persistencia
de mining en `PillarMiningRepository` es **append-only e inmutable**: cada
`PillarMiningRun` se identifica por `(evaluation_id, pillar_id, result_scope)` y
se inserta con `ON CONFLICT DO NOTHING` validando `content_hash` (un conflicto
con contenido distinto lanza `ValueError` en lugar de sobreescribir historia).
Las unidades y métricas se insertan por lotes (y vía `COPY` con `psycopg` en
PostgreSQL).

## Pruebas

`tests/pillars/test_market_bookie_coverage.py` contiene 5 pruebas que verifican
el aislamiento de cobertura y el contrato v5:

1. `test_one_book_produces_success_without_required_counterparts`: para P2 y P3,
   cada bookmaker (`302`, `3`, `4`) en solitario produce `status == "ACTIVE"`,
   construye y valida un `PillarMiningRun` mediante `P2MiningAdapter` /
   `P3MiningAdapter`, y deja celdas `MISSING` en `coverage`.
2. `test_different_books_in_ft_and_half_remain_independent`: bookmakers
   distintos en FT y 1H mantienen el pilar `ACTIVE` con `FT_1H` en `None`.
3. `test_invalid_book_does_not_poison_valid_counterpart`: precios inválidos
   (`"1"`, `"0"`, `"-2"`, `"NaN"`, `"Infinity"`) marcan `INVALID` en `coverage`
   para esa casa sin afectar la contraparte válida (`status == "ACTIVE"`).
4. `test_same_contract_source_ambiguity_is_local`: la ambigüedad de proveedor en
   el mismo contrato marca `AMBIGUOUS` localmente para Pinnacle (`302`) sin
   bloquear a bet365 (`3`).
5. `test_periods_are_not_mixed_even_between_exchange_sides`: en P3 con Betfair
   `back` en `Full Time` y `lay` en `Full Time Including Overtime`, selecciona
   `Full Time Including Overtime` sin mezclar periodos (`BACK_LAY_RELATION` y
   `REPRESENTATIVE.EDGE` permanecen `None`).
