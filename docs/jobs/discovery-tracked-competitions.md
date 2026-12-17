# Jobs de competiciones trackeadas

Dos jobs independientes mantienen completos los eventos de `modules/competition/tracked_competitions.py`, la única lista que usan. Leen los feeds por temporada de SofaScore, no el calendario por fecha de [Daily Discovery](daily-discovery.md).

| | `tracked_discovery` | `tracked_recovery` |
|---|---|---|
| Responsabilidad | Descubrir partidos futuros | Reparar partidos ya jugados, ausentes o sin resultado |
| Endpoint | `/unique-tournament/{ut}/season/{s}/events/next/{page}` | `/unique-tournament/{ut}/season/{s}/events/last/{page}` |
| Ejecución | Después de cada pase configurado de Daily Discovery | Al terminar Midnight Sync, que recoge resultados y puede borrar eventos |
| Comando | `python main.py tracked-discovery [--pages N]` | `python main.py tracked-recovery [--pages N]` |

## Configuración

`TRACKED_DISCOVERY` y `TRACKED_RECOVERY`, en `infrastructure/settings/discovery.py`. Reiniciar el proceso aplica los cambios; los valores inválidos fallan al arrancar.

- `enabled`: activa la ejecución programada. El comando manual funciona igual.
- `pages`: páginas por temporada, de unos 30 eventos. `--pages` lo sustituye solo en esa corrida.
- `after_daily_passes` (discovery): pases de Daily que lo disparan. Sus horas viven en `SOFASCORE`.
- `interval_days` (ambos): 1 = cada día, 2 = un día sí y otro no. Cuenta días de calendario, así que reiniciar el proceso no altera la frecuencia.
- `filters`: política de admisión. Las reglas de ronda siguen en `SOFASCORE`.

En deportes con muchos partidos diarios una página cubre poco: en MLB, unos 2 días. Subir `pages` al espaciar las corridas.

Por ejemplo, para que discovery corra solo tras el pase de la mañana, cada dos días:

```python
TRACKED_DISCOVERY = TrackedDiscoverySettings(
    after_daily_passes=frozenset({"actualizacion"}),  # 08:07; "anticipada" es 17:07
    interval_days=2,
    pages=2,
)
```

## Funcionamiento

1. `tracked_tournaments.py` agrupa las competiciones por `unique_tournament_id`. Apertura y Clausura de Argentina se consultan una sola vez.
2. `season_selection.py` une las ediciones del año más reciente publicadas por el proveedor y las del año más reciente en la DB. Así entra una temporada nueva sin intervención y no se abandona la que aún termina.
3. `season_events.py` recorre las páginas. Un 404 o `hasNextPage=false` termina el feed; cualquier otro error deja incompleto ese torneo y el job continúa con los demás.
4. `discard_review.py` consulta `/event/{id}` para los IDs bloqueados por la [memoria de descartes](event-discard-memory.md) y los libera solo si su estado actual ya no es descartable.
5. `admitted_events.py` normaliza y escribe el lote. Lo comparte con Daily Discovery.

Estos módulos están en `modules/jobs/discovery/`. Cada job solo define qué dirección lee, qué estados acepta y qué hace con ellos:

- **Discovery** inserta o actualiza los futuros, incluido su horario y una `season_id` que faltara.
- **Recovery** inserta los terminados ausentes y entrega los que no tienen resultado a `collect_batch`, el flujo de [resultados](results-collection.md). No reescribe los que ya lo tienen.

Un partido ya jugado que el proveedor sigue mostrando como `Not started` se omite y se recupera en una corrida posterior. Los cancelados y aplazados se omiten; su borrado sigue siendo del flujo de resultados. Ninguno de los dos jobs obtiene cuotas.

## Operación

Ambos corren en el canal maintenance. `tracked_discovery` se encola como trabajo propio: su fallo no cambia el estado de Daily, y `daily-discovery` ejecutado a mano no lo encadena. Un heartbeat sin deportes pendientes tampoco; un reintento que sí trabaja, sí.

`tracked_recovery` se encola cuando Midnight Sync termina, tarde lo que tarde. Si Midnight se aplaza, espera a su reintento; si falla con error, recovery no corre ese día y la siguiente corrida relee las mismas páginas. `midnight` ejecutado a mano no lo encadena.

No guardan progreso: cada corrida vuelve a leer las páginas más cercanas. El resumen informa contadores e `incomplete_tournaments`, y el comando termina con error si hay alguno. Para un hueco más antiguo que las páginas configuradas, usar `tracked-recovery --pages N`.
