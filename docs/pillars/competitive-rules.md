# Reglas competitivas de P1

## Responsabilidades y flujo

`competition_ids.py` define las identidades del proveedor; `tracked_competitions.py` decide qué competiciones procesa el flujo principal; `competition_profiles.py` configura tamaño, duración, puntuación, standings y objetivos. `competitive_rules.py` define los tipos y la puntuación compartida, y `standings_policies.py` declara los criterios de clasificación por competición.

P1 resuelve el perfil una vez en `_prepare_p1`, antes del historial. `CompetitionContext` transporta los metadatos del perfil y `competitive_rules`. La construcción de tablas consulta ese mismo perfil por el ID canónico del evento, sin inferencia por deporte, nombres o temporada. El historial sigue seleccionando resultados mediante sus IDs de temporada y fechas; esos IDs no eligen otra regla deportiva.

Las competiciones con perfil y temporada utilizan el servicio de historial de DB, que calcula las tablas antes de cada partido y excluye el evento analizado y los partidos posteriores. No existe una lista adicional de competiciones recolectadas para habilitar esa ruta. Las solicitudes sin perfil o sin temporada conservan la consulta de historial por API.

Los destinos conservan información descriptiva. El tamaño y la duración de cada edición y fase solo existen en `edition_standings_formats` y se leen con `resolve_standings_format`. El catálogo no se guarda con las evaluaciones: cada una guarda solo el formato resuelto de su propia temporada (`current_season_format`). `get_competition_profile(identity, season_year)` consulta primero `HISTORICAL_PROFILES` cuando existe una configuración específica para esa edición (por ejemplo, Argentina 2025/2026, Liga Portugal 2025 o AHL 2025) y usa el perfil vigente de `COMPETITION_PROFILES` en los demás casos; a su vez, `resolve_standings_format` selecciona el tamaño y la duración propios de cada edición (por ejemplo, NHL con 82 partidos en 2025 y 84 desde 2026). Un ID desconocido no recibe una configuración alternativa desde la base o la API: el contexto queda sin metadatos deportivos y el cálculo de tablas informa del perfil ausente.

M1, M4, M7 y Totals leen los metadatos del contexto. M4 y M7 no reconstruyen el tamaño contando filas ni suponiendo 20. M1 conserva la comprobación de cobertura. Las tablas y resultados permanecen en `streak_analysis`.

La captura existente de `p1` incluye identidad, contexto y análisis antes del cálculo. La serialización de dataclasses incorpora las reglas y sus términos canónicos sin añadir argumentos, duplicar el historial ni cambiar `input_refs`. No se alteran los identificadores de módulos ni componentes de minería.

## Estados y semántica

- **Ausente:** el perfil no contiene una regla de ese objetivo. No equivale a frontera desconocida.
- **Pendiente (`PENDING`):** el objetivo existe, pero falta determinar su frontera efectiva, elegibilidad o tabla decisoria. Los puestos base conocidos pueden registrarse sin autorizarlos como frontera efectiva.
- **Configurado (`CONFIGURED`):** regla deportiva confirmada en el perfil. Su cálculo todavía puede requerir soporte de M5.

Cada regla incorpora destino, vía, ámbito de tabla, alcance temporal, selección, zona y referencia cuando están resueltas; el desplazamiento de temporada hacia competiciones destino externas se declara en `QualificationSources.destination_season_offset`. Los campos vacíos expresan información pendiente; no activan valores por defecto deportivos.

Los valores canónicos son `COMPETITION_QUALIFICATION`, `PHASE_QUALIFICATION` y `DIVISION_RETENTION`. M5 devuelve `NO_APPLICABLE_OBJECTIVE` solo para un equipo sin ninguna frontera en las escaleras de su competición. Se mantienen `objective_type`, `points_cutoff`, `gap`, `n_league` y `final_cost`.

## Catálogo y revisión deportiva

Los 24 perfiles se conservan en `competition_profiles.py`. La migración de vocabulario mantiene todos los rangos, cupos, tamaños y puntuaciones actuales. No certifica su exactitud deportiva. Se retiraron las fuentes anteriores y la investigación de fronteras queda para una revisión posterior del vocabulario.

## Cálculo y diagnósticos de M5

Se conserva la activación al 70 %, con partidos regulares restantes. M5 no reinterpreta los objetivos: lee las fronteras de `modules/competition/competitive_boundaries.py`, que traduce `berth_allocation.berths` y los objetivos de permanencia a escaleras de resultados ordenadas de mejor a peor:

- **Externa:** plazas TABLE y TOURNAMENT, en el orden de prioridad del motor (por ejemplo UCL > UEL > UECL).
- **De fase:** plazas PHASE (por ejemplo PLAYOFFS > PLAY_IN).
- **Permanencia:** salvado > playoff de descenso > descenso directo, desde los objetivos `DIVISION_RETENTION`. Los de rango usan la tabla general del torneo; los de los más bajos (`LOWEST_POINTS` anual, `LOWEST_POINTS_AVERAGE` por promedio) forman una escalera por regla, en el orden declarado, y cada una deja fuera a los clubes que una regla anterior ya hace descender, como el motor de plazas.

Cada escalera se mide sobre la tabla que la decide (`table` en cada frontera): la del evento (`tournament`), la tabla anual de `berth_allocation.table` (`annual`, Clausura de Argentina y de Liga MX) o el promedio de `berth_allocation.multiseason_records` (`multiseason_average`). Un club que ya desciende por una regla anterior no tiene frontera en las siguientes.

En cada escalera el equipo **defiende** el resultado que ocupa frente al rival más cercano que no lo tiene ni uno mejor, y **persigue** el siguiente mejor frente a su titular más cercano por tabla. El `gap` se mide en puntos de `scoring`; el horizonte es lo que aún puede sumar quien debe cerrar la distancia: el rival al defender, el propio equipo al perseguir. `urgency = clamp(1 − max(gap, 0) / horizonte, 0, 1)` y un horizonte cerrado vale 0.

Cada frontera separa dos resultados tipados, `better_outcome` y `worse_outcome`: un `QualificationDestination` o un `SportingOutcome` (`NO_BERTH`, `DIVISION_RETAINED`, `RELEGATION_PLAYOFF`, `DIRECT_RELEGATION`). Al defender, el resultado peor es el siguiente que podría obtener el equipo en su tabla tras cruzar el corte. Si no hay un resultado inferior por tabla, queda sin plaza. El rival determina la distancia y el horizonte. Al perseguir, el resultado peor es el que ocupa el propio equipo. Los destinos se identifican por identidad, fase, ronda y vía. `outcome` contiene la etiqueta legible.

La NBA distingue las posiciones 7–8 y 9–10 de cada conferencia mediante `play_in_entry`. Las primeras dan dos oportunidades de avanzar y usan la categoría `PLAY_IN` con valor `0.4675`. Las segundas requieren dos victorias y su destino tiene un valor explícito de `0.3000` en el perfil NBA. Las diferencias de valor de los cortes 6/7, 8/9 y 10/11 son `0.2550`, `0.1675` y `0.3000`, respectivamente, antes de aplicar la urgencia.

En NHL y MLB, al defender una plaza se vuelven a asignar las plazas de división y Wild Card con cada perseguidor que pueda superar al equipo por sí solo. Si el equipo conserva el mismo destino, ese perseguidor no genera un coste por perderlo. Si cae de un pase directo a una ronda inferior de MLB, se valora esa transición. Esta comprobación modela un perseguidor a la vez. Dos perseguidores pueden agotar una vía alternativa que habría resistido a cada uno por separado.

Si una reasignación abierta queda pendiente, la frontera conserva el rival, la brecha y el horizonte. Su coste queda sin calcular y `cost_upper_bound` registra el máximo posible, calculado con el valor de la plaza en riesgo y su urgencia. M5 devuelve `INSUFFICIENT_DATA` con motivo `UNRESOLVED_WILD_CARD_FALLBACK` si ese máximo puede superar el mayor coste ya resuelto. Las demás fronteras siguen calculándose y quedan en el diagnóstico. Si una de ellas determina el máximo de todos modos, M5 sigue activo.

**coste = (valor del resultado mejor − valor del resultado peor) × urgencia.** El valor de cada destino lo declara el perfil en `CompetitionRules.competitive_values` (`CompetitiveValue`): una categoría compartida (`CompetitiveValueCategory`) o un valor explícito entre 0 y 1. Los campos del destino que no se declaran casan con cualquiera y gana la declaración más específica. El valor es independiente de la prioridad de asignación del motor. M5 fija la escala de las categorías:

| Categoría o resultado | Valor |
|---|---:|
| `DIVISION_RETAINED` | 1.00 |
| `PLAYOFFS_BYE` (postemporada saltando una ronda) | 0.85 |
| `PLAYOFFS` | 0.7225 |
| `CONTINENTAL_ELITE` (UCL, Libertadores, AFC Elite, Concachampions) | 0.70 |
| `CONTINENTAL_ELITE_QUALIFYING` | 0.525 |
| `PLAY_IN` | 0.4675 |
| `CONTINENTAL_SECOND` (UEL, Sudamericana, AFC Two) | 0.455 |
| `RELEGATION_PLAYOFF` | 0.45 |
| `CONTINENTAL_SECOND_QUALIFYING` | 0.35 |
| `CONTINENTAL_THIRD` (Conference) | 0.28 |
| `NO_BERTH`, `DIRECT_RELEGATION` | 0 |

Las anclas conservan las severidades anteriores (0.70 continental, 0.85 fase) y el resto son fracciones de ellas; quedan pendientes de calibración con fronteras reales. Así, caer de la UCL a la UEL (0.245) cuesta menos que quedarse sin plaza (0.70), y un playoff de descenso amortigua la caída (0.55 frente a 1.00).

El coste del equipo es el de su frontera más cara, no la suma (en empate, defender). **M5 = clamp((coste local − coste visitante) ÷ 1.0)**: la referencia es fija, así que una presión leve de un solo lado sigue siendo leve en lugar de saturar a ±1. Las tablas por porcentaje guardan victorias como puntos y, con el mismo número de partidos por equipo, ordenan igual que las victorias: se calculan con la misma medida.

Las copas se usan así: el titular de una copa ganada tiene su destino asegurado y no es rival para ese destino ni para los peores, pero sí para los mejores; una plaza de copa reasignada a la tabla amplía la zona; una plaza de copa pendiente no define frontera y el motor ya proyecta los titulares de tabla.

Cuando cualquiera de los dos equipos tiene una frontera indeterminada, ambos costes operativos se anulan, el estado es `INSUFFICIENT_DATA` y el lado es `NONE`; los demás módulos continúan.

| Motivo | Significado |
|---|---|
| `MISSING_COMPETITION_RULES` | No hay perfil vigente para el ID canónico del evento. |
| `MISSING_OBJECTIVE_RULES` | El perfil no declara objetivos. |
| `MISSING_BERTH_ALLOCATION` | El perfil declara plazas, pero el evento no tiene asignación; por ejemplo, plazas solo de fase con grupo desconocido. |
| `MISSING_COMPETITION_QUALIFICATION_BERTHS` / `MISSING_PHASE_QUALIFICATION_BERTHS` | El perfil declara ese tipo de plaza y no se asignó ninguna a la tabla del equipo, aunque sí otras plazas del evento. |
| `MISSING_PARTICIPANT_IDENTITY` | La fila del equipo no tiene identidad de proveedor para encontrar sus plazas. |
| `UNRESOLVED_OBJECTIVE_BOUNDARY` | El perfil tiene un objetivo `PENDING`: sus fronteras no se omiten en silencio. |
| `MISSING_COMPETITIVE_VALUE` / `AMBIGUOUS_COMPETITIVE_VALUE` | Una frontera con urgencia positiva lleva a un destino sin valor declarado, o con dos igual de específicos que difieren. `unvalued_boundary` nombra el destino. |
| `INVERTED_COMPETITIVE_VALUE` | El resultado mejor vale menos que el peor: configuración inválida. |
| `RELEGATION_DECIDER_REQUIRED` / `AVERAGE_RELEGATION_DECIDER_REQUIRED` | Empate en el corte de un descenso por los más bajos: el reglamento pide un desempate, no el orden alfabético. Quedan indeterminadas esa frontera y las reglas que dependen de ella. |
| Incidencia de la plaza (`SHARED_POSITION`, `OFFICIAL_TIEBREAK_PENDING`, …) | Una plaza de tabla de la población del equipo no tiene titular. |

En la tabla anual, `gap` es la diferencia de puntos anuales y el horizonte, `scoring.maximum_per_game` × partidos anuales restantes. En el promedio, `gap` son los puntos que necesita quien cierra la distancia para que su promedio final alcance el del otro si este no suma más: puntos del otro ÷ (sus partidos + restantes) × (partidos propios + restantes) − puntos propios; con los mismos partidos equivale a la diferencia de puntos. `points_cutoff` es el valor del rival en esa tabla: puntos o promedio.

Una escalera cuya tabla falta o está incompleta no se evalúa: se lista en `unsupported_boundaries` con el motivo y M5 sigue con las demás. `MISSING_ANNUAL_TABLE`: no hay tabla anual. `INCOMPLETE_ANNUAL_TABLE`: algún club no tiene en la tabla anual los partidos restantes que le quedan en el torneo, es decir, faltan partidos del torneo anterior (Liga MX 2025-26 tiene guardados 20 de 153 partidos del Apertura). `MISSING_MULTISEASON_RECORD` / `INCOMPLETE_MULTISEASON_RECORD`: no hay promedios para todos los clubes. Una regla de descenso posterior a una omitida también se omite, porque depende de quién desciende antes. Las reglas de otro tipo se listan como `retention:{método}:{agregación}`.

Quién desciende por los puntos anuales o el promedio lo decide `resolve_relegation`, el mismo del motor de plazas.

Cada equipo conserva en `raw` la frontera elegida (`boundary_side`, `outcome`, `better_outcome`, `worse_outcome`, `value_better`, `value_worse`, `value_source`, `rival`, `points_cutoff`, `gap`, `horizon`, `urgency_factor`, `final_cost`) y todas las candidatas en `boundaries`. M5 ya no emite `m5_strength`: la intensidad la clasifica P1 con sus umbrales. `NO_APPLICABLE_OBJECTIVE` con estado `ACTIVE` distingue presión calculada cero de información insuficiente.

## Límites y mantenimiento

Los perfiles se seleccionan únicamente por ID canónico. Un ID desconocido o ausente recibe `competitive_rules=None` y metadatos deportivos sin resolver; no se intenta adivinar el perfil mediante nombres, caché ni datos del proveedor. Para un ID conocido, `get_competition_profile(identity, season_year)` aplica el perfil de `HISTORICAL_PROFILES` cuando esa edición tiene un override específico (por ejemplo, Argentina 2025/2026, Liga Portugal 2025 o AHL 2025) y el perfil vigente de `COMPETITION_PROFILES` en los demás casos; además, `resolve_standings_format` selecciona el tamaño y la duración propios de cada edición (por ejemplo, NHL con 82 partidos en 2025 y 84 a partir de 2026).

No se añaden adquisiciones, migraciones ni reconstrucciones históricas. El filtro de temporada regular y la lista operativa permanecen vigentes. Las tablas por grupos solo pueden calcularse si el análisis existente expone identificador de grupo, posiciones locales y población completa; no se fabrican a partir de una tabla general.

Para actualizar la configuración vigente se modifica el `CompetitionRules` asociado al ID canónico en `competition_profiles.py`. Los campos y fórmulas generales de resultados y los contratos de minería conservan su forma.

## Verificación

Las pruebas de paridad usan una política sintética explícita equivalente a la anterior. Las pruebas de perfiles cubren las identidades, permanencia con/sin eliminatoria, ligas pequeñas, ausencia de descenso, clasificación de fase, separación de grupos, fronteras pendientes, porcentajes, Wild Cards, independencia de nombres de temporada y resolución antes del historial con metadatos completos. Las pruebas existentes de instrumentación verifican captura inmutable y contratos de minería.

## Ejemplo comprobado: evento 447123, Parma–Udinese

El archivo guardado identifica Serie A con `competition_id=88` y la temporada como `Serie A 26/27`. Antes, la lectura de esa etiqueta dejaba el perfil vacío. Ahora se busca por `CompetitionIdentity` (`competition_ids.SERIE_A`): el contexto recibe 20 equipos, 38 partidos y las reglas de Serie A, con el formato de la edición en `current_season_format`.

La comprobación se realizó leyendo los JSON existentes, resolviendo un contexto nuevo y calculando Side y Totals en memoria. No se reescribieron los JSON ni las evaluaciones previas. M4 y M7 utilizan 20 desde el contexto. M5 recibe el perfil y sus 3 puntos por victoria; permanece inactivo porque la referencia de 9 partidos de 38 representa un 23.68 %, inferior al 70 %. Side conserva `NO_BET`.

## Puntuación, clasificación y agrupación compartidas

`ScoringRules` define una sola vez los puntos de victoria regular, victoria en prórroga, empate, derrota en prórroga y derrota regular. La tabla general y las minitablas de desempate usan `scoring.points(stats)`; M5 usa `scoring.maximum_per_game` para el horizonte restante. No existe otro `points_per_win` configurable. El campo de diagnóstico de M5 conserva ese nombre como resultado derivado.

`standings` contiene una política propia de la competición, con métrica principal, criterios ordenados y confirmaciones pendientes. La puntuación se mantiene separada. Las políticas pueden distinguir tablas provisionales y finales y ejecutar minitablas o los procedimientos de NBA, MLB y NFL. `grouping_method` selecciona tabla general, conferencia, liga, división o grupo, y determina si el contexto describe una tabla única o varias. No hay un interruptor global que cambie esa agrupación.

Ejemplo Serie A: el perfil 88 utiliza `FOOTBALL_SCORING` y la política `SERIE_A`. Una victoria y un empate producen 4 puntos tanto en la tabla general como en una minitabla. Tres partidos restantes representan un máximo de 9 puntos para M5. Cambiar la puntuación compartida cambia los tres cálculos; cambiar el orden de desempate no cambia cuántos puntos concede una victoria.

M5 calcula los partidos y puntos restantes por participante, utilizando sus propios partidos jugados. El avance global de la liga solo determina la ventana de temporada madura; un tercero que haya terminado su calendario no cierra la ventana de ambos participantes. Los diagnósticos `games_remaining` y `max_points_remaining` contienen las claves `home` y `away`, y cada equipo incluye también sus propios valores.

El flujo propaga `debug_mode` al motor de tablas como `send_debug_standings`. Cuando está activo, la tabla se escribe en el log tanto en cálculos nuevos como en lecturas de caché. Este reporte del motor no envía mensajes de Telegram.

Todos los perfiles comparten los tipos de `rule_terms.py`.

La agrupación argentina está declarada como grupos. Si los datos no permiten asignar un equipo a su grupo, queda identificado como `UNKNOWN`; no se inventa su pertenencia. M5 exige los grupos y poblaciones correctos para operar. La tabla anual y los promedios los declara solo el Clausura, porque necesitan las dos mitades de la temporada; el Apertura solo tiene los octavos por grupo. Los promedios suman las temporadas anteriores según su formato: `SeasonAggregateProfile.earlier_formats` declara la Liga Profesional 2024 (28 clubes, 27 partidos, sin playoffs), y 2025 usa Apertura y Clausura en fase regular.

## Identidades y términos canónicos

[`competition_ids.py`](../../modules/competition/competition_ids.py) declara identidades de proveedor y nombres. Cada referencia distingue la fila concreta, incluida una previa, mediante `source`, `source_unique_tournament_id` y `source_tournament_id`. `destination_phase` expresa la fase deportiva con vocabulario común.

[`rule_terms.py`](../../modules/competition/rule_terms.py) documenta los campos y el vocabulario general: objetivos, vías, fases destino, estados, selección, ámbitos, agrupación y métrica. `DestinationPhase` contiene `LEAGUE_PHASE`, `GROUP_STAGE`, `QUALIFICATION_ROUND`, `PLAY_IN` y `PLAYOFFS`; la etapa previa al inicio de una competición es `QUALIFICATION_ROUND`. `CompetitionRound` precisa la ronda de entrada y las rondas de los cuadros de copa con los valores de `events.round`; las rondas equivalentes entre ligas comparten valor (la serie de división de MLB y la ronda divisional de NFL son `quarterfinal`). `AccessPath` (`DIRECT` o `PLAYOFF`) describe tanto la vía de clasificación como la de descenso. Los nombres comerciales se describen en `note`.

`COMPETITION_QUALIFICATION` usa `destination_competition_identity` y `destination_phase`. `PHASE_QUALIFICATION` usa `destination_phase` y puede añadir una identidad cuando SofaScore tiene un torneo separado para esa fase, como NBA Playoffs o NBA Play-In. `DIVISION_RETENTION` usa `relegation_path`, no una fase de clasificación. Las dataclasses rechazan destinos de fase ausentes en reglas configuradas, combinaciones contradictorias, vías incompatibles y reglas configuradas por rango sin puestos.

El nombre legible vive en `destination_competition_identity.competition_name` y se serializa dentro de esa identidad, también en el diagnóstico de M5. Los identificadores del proveedor determinan la igualdad de la identidad.

Una plaza directa a la ronda clasificatoria de Champions se configura con la identidad y nombre de Champions Qualification, fase `QUALIFICATION_ROUND` y vía `DIRECT`. `destination_phase` identifica la fase concreta; `qualification_path` identifica cómo se llega a ella. Acceder al propio Play-In usa fase `PLAY_IN` y vía `DIRECT`.

Una vía desconocida se representa con `None` únicamente en una regla `PENDING`. En esas reglas también puede faltar la fase cuando todavía no se conoce el destino deportivo concreto. Puede faltar el ID de destino en una clasificación externa pendiente cuando no exista una fila general apropiada; se conserva la identidad específica y la fase, sin sustituir un destino directo por una fila de grupo o eliminatorias.

Las referencias generales de `CONMEBOL_LIBERTADORES`, `CONMEBOL_SUDAMERICANA` y `AFC_CHAMPIONS_LEAGUE_TWO` utilizan identidades de familia con `source_tournament_id=None`, mientras que sus previas conservan su identificador específico de torneo. Con este diseño todos los objetivos continentales están en estado `CONFIGURED` y el catálogo no tiene objetivos `PENDING`.

El catálogo construye `CompetitionRules` directamente. Los constructores de objetivos completan tipo y puesto de referencia. El constructor externo se llama `create_competition_qualification_rule`; no hay un wrapper para generar tuplas de reglas pendientes. Copa del Rey y EFL Cup están configuradas en `tournament_berths` con `reallocate_to_table=True`.


Las referencias deportivas usan `CompetitionIdentity(source_unique_tournament_id,
source_tournament_id, source="sofascore")`. La pareja distingue, por ejemplo,
Conference League `(17015, 138316)` de Conference League Qualification
`(17015, 93604)`. El nombre de destino conserva el sufijo Qualification.
Los 24 perfiles se buscan por identidad exacta de proveedor; las referencias de
familia continental utilizan `source_tournament_id=None`, y todos los objetivos
del catálogo están en estado `CONFIGURED` (0 objetivos `PENDING`).
El contexto de P1 usa sus campos del proveedor directamente. Los consumidores
que reciben claves foráneas locales las resuelven mediante el repositorio; la
lista de seguimiento también traduce sus identidades a IDs de la base actual.
Los IDs autoincrementales siguen siendo claves internas y no aparecen como
identificadores en la configuración deportiva. Una nueva fila del proveedor
requiere actualizar su referencia específica en el catálogo.
