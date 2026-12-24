# Identidades y reglas competitivas

Actualizado: 31 de octubre de 2026.

Este documento describe el modelo acordado. Las fuentes deportivas anteriores permanecen retiradas y los límites se conservan hasta una revisión posterior. La identidad de los destinos se contrastó mediante consultas de solo lectura al catálogo local.

## Responsabilidades

| Módulo | Responsabilidad |
|---|---|
| `competition_ids.py` | Constantes de IDs y nombres legibles del catálogo. |
| `rule_terms.py` | Conceptos deportivos generales y significado de todos los campos. |
| `competitive_rules.py` | Dataclasses inmutables y validación de coherencia. |
| `competition_profiles.py` | Configuración deportiva por competición. |
| `standings_policies.py` | Orden y desempates de las tablas. |
| `tracked_competitions.py` | Selección operativa de competiciones procesadas. |

Las identidades concretas son datos; no forman parte del enum de comportamientos. Las referencias deportivas en `competition_ids.py` usan `CompetitionIdentity(source_unique_tournament_id, source_tournament_id, source="sofascore")`, nunca claves autoincrementales locales `competition_id`. La pareja distingue, por ejemplo, Conference League `(17015, 138316)` de Conference League Qualification `(17015, 93604)`, conservando el sufijo Qualification en el nombre de destino. El cálculo no necesita acceder a la base de datos para resolver sus nombres; los consumidores que reciben claves foráneas locales las resuelven mediante el repositorio, y la lista de seguimiento traduce sus identidades a IDs de la base actual.

## Destinos

| Objetivo | Campo de destino |
|---|---|
| `COMPETITION_QUALIFICATION` | `destination_competition_identity`: otra competición o su fila de previa. |
| `PHASE_QUALIFICATION` | `destination_phase`: fase actual; `destination_competition_identity` opcional para un torneo distinto de esa fase. |
| `DIVISION_RETENTION` | Ninguno; conservar la categoría actual ya está expresado por el tipo. |

`DestinationPhase` contiene `LEAGUE_PHASE`, `GROUP_STAGE`, `QUALIFICATION_ROUND`, `PLAYOFFS` para la fase de disputa del título posterior a la clasificación regular, y `PLAY_IN` para la fase previa que decide el acceso a playoffs. `CompetitionRound` identifica la ronda concreta de entrada dentro de esa fase cuando se conoce (por ejemplo, `ROUND_OF_16` o `QUARTERFINAL`). Esa descripción no permite calcular exenciones ni ventajas por saltarse rondas.

El nombre legible vive en `destination_competition_identity.competition_name` y se serializa dentro de esa identidad, también en el diagnóstico de M5. Los identificadores del proveedor determinan la igualdad de la identidad.

## Referencias verificadas

Para distinguir filas se revisaron nombre canónico y visible, slug, unique_slug, categoría, proveedor e IDs del proveedor; se contrastaron deporte y género de los eventos cuando estaban disponibles. Se inspeccionaron también los demás campos de la fila. Los nombres por sí solos no distinguen grupos, fases ni deportes homónimos.

| Referencia | IDs SofaScore (unique / tournament) | Ámbito de la fila |
|---|---:|---|
| UEFA Champions League | 7 / 138314 | General |
| UEFA Champions League, Qualification | 7 / 1339 | Previa |
| UEFA Europa League | 679 / 138315 | General |
| UEFA Europa League, Qualification | 679 / 10910 | Previa |
| UEFA Conference League | 17015 / 138316 | General |
| UEFA Conference League, Qualification | 17015 / 93604 | Previa |
| AFC Champions League Elite | 463 / 1085 | General |
| AFC Champions League Elite, Qualification | 463 / 10172 | Previa |
| AFC Champions League Two, Qualification | 668 / 19500 | Previa; no sustituye una referencia general |
| CONMEBOL Libertadores, Qualification | 384 / 14805 | Previa |
| CONCACAF Champions Cup | 498 / 9895 | General |
| Champions Hockey League | 494 / 116755 | General |
| Copa del Rey | 329 / 150 | Fútbol; no futsal, baloncesto ni balonmano |
| EFL Cup | 21 / 17 | Fútbol |

La fase de destino se expresa en `destination_phase` (por ejemplo, `QUALIFICATION_ROUND`) y la vía en `qualification_path` (`AccessPath`, por ejemplo, `DIRECT` o `PLAYOFF`). La identidad señala la fila específica del proveedor, incluida una previa; destination_phase expresa su significado deportivo canónico.

No se presupone el número de ronda de acceso. Las filas adicionales de play-off UEFA no se emplean para inventar una ronda aún no investigada.

## Registros generales ausentes

AFC Champions League Two, CONMEBOL Libertadores y CONMEBOL Sudamericana solo tienen filas de grupos, previa o eliminatorias en el catálogo consultado. Incluso las filas 360/363 con slug general tienen un nombre visible de eliminatorias. Siguiendo la decisión acordada, no se usan como sustituto de una identidad general de acceso directo.

Cuando el proveedor solo ofrece registros por fase, se usa una identidad de familia con `source_unique_tournament_id` y `source_tournament_id=None`; `destination_phase` identifica el destino deportivo. Así AFC Champions League Two, Libertadores y Sudamericana tienen identidad a nivel de torneo sin apuntar a un grupo o a una eliminatoria concreta, y las reglas de Libertadores y Sudamericana de Argentina quedan en estado `CONFIGURED` (0 reglas `PENDING` en el catálogo actual).

No se crean IDs ficticios ni se insertan registros en la base de datos.

## Ejemplos

```python
create_competition_qualification_rule(
    start=1,
    end=4,
    destination_competition_identity=competition_ids.UEFA_CHAMPIONS_LEAGUE,
    destination_phase=DestinationPhase.LEAGUE_PHASE,
    path=AccessPath.DIRECT,
)

create_phase_qualification_rule(
    start=1,
    end=8,
    destination_phase=DestinationPhase.PLAYOFFS,
    note="Entry round: quarterfinals.",
)
```

Los números ilustran la configuración conservada; no constituyen una confirmación reglamentaria. Los nombres comerciales y formatos de series pueden figurar en `note`. Una condición que seleccione equipos, como la reasignación desde una copa, requiere datos/reglas explícitos cuando se implemente.

## Validación y verificación

La dataclass rechaza destinos incompatibles con el tipo de objetivo, vías de descenso en clasificaciones, ausencia de destino en reglas externas configuradas, fases desconocidas y selecciones configuradas por rango sin puestos. Una identidad pendiente puede estar ausente sin inventar un destino.

El catálogo actual comprende 24 perfiles y 83 reglas de objetivos, con 0 reglas en estado `PENDING` (incluidas las clasificaciones de Argentina a Libertadores y Sudamericana, ya en estado `CONFIGURED`). Los perfiles se buscan por identidad exacta de proveedor; el contexto de P1 usa sus campos del proveedor directamente y una nueva fila del proveedor requiere actualizar su referencia específica en el catálogo.

Las pruebas cubren nombres explícitos, destinos internos/externos, IDs de previa, identidades pendientes, combinaciones inválidas, serialización y consumidores actuales.

Copa del Rey y EFL Cup están configuradas activamente en `QualificationSources.tournament_berths` y sus plazas son asignadas por `modules/competition/berth_allocation_engine/`.
