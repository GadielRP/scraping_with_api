# Memoria de descartes y escritura de eventos por lotes

## Comportamiento

Discovery admite eventos según la política `DiscoveryFilters` de cada job
(`future_only=True` por defecto en Daily, Dropping, Secondary y OddsPapi;
`future_only=False` en `tracked_recovery`).
Cuando un consumidor decide eliminar un evento, entrega un `DeletionBatch` con
la clasificación de `results_parser`, la identidad del proveedor y su evidencia.
El repositorio registra la memoria y elimina el evento en la misma transacción.
Un fallo revierte ambas operaciones. El parser sigue clasificando sin acceder a la DB.

Por defecto se memorizan `canceled`, `finished_empty_score` y `not_found`.
`canceled` incluye postponed y walkover; `not_found` corresponde exclusivamente
al 404 del endpoint `/event/{id}`, con motivo `event_endpoint_not_found` y snapshot
vacío porque no hubo respuesta del evento. Los errores de red y los 404 de cuotas
no generan esta evidencia. `not_started` sigue eliminándose según la política del
consumidor, pero no genera memoria por defecto. Una lista de IDs sin evidencia
es una eliminación administrativa: no se infiere que sus eventos sean canceled.

La tabla `event_discard_memory` tiene clave `(source, source_event_id)` y no tiene
FK al evento eliminado. Conserva el ID canónico original, kind, motivo, origen,
fechas de observación y descarte, versión de política y un snapshot JSON con
`status` (code, description, type), `homeScore`, `awayScore`, `winnerCode` y
`startTimestamp`, si esos campos estaban presentes. No convierte campos ausentes
en null ni modifica sus valores originales.

La memoria bloquea esa identidad incluso si discovery muestra otro estado.
La excepción son las competiciones trackeadas: sus jobs consultan `/event/{id}` y
liberan el descarte si el estado actual ya no es descartable, por ejemplo tras
reprogramar un partido. Ver [jobs de competiciones trackeadas](discovery-tracked-competitions.md).
No bloquea IDs iguales de otro proveedor ni interpreta sus estados.
Los encuentros posteriores no renuevan `discarded_at`. No recupera descartes
históricos ni elimina retroactivamente los eventos recreados antes de instalarla.

## Configuración

Las variables se cargan al iniciar el proceso. Reiniciarlo aplica sus cambios.
`Config` es la fuente única de valores por defecto; `DiscardSettings` crea una
instantánea tipada y valida que los valores positivos y los kinds sean elegibles.

| Variable | Valor por defecto | Función |
| --- | --- | --- |
| `EVENT_DISCARD_MEMORY_ENABLED` | `true` | Registrar y consultar la memoria |
| `EVENT_DISCARD_MEMORY_KINDS` | `canceled,finished_empty_score,not_found` | CSV de kinds que se registran y bloquean |
| `EVENT_DISCARD_MEMORY_RETENTION_DAYS` | `3` | Antigüedad mínima desde el descarte para limpiar |
| `EVENT_DISCARD_MEMORY_CLEANUP_ENABLED` | `true` | Habilitar eliminación de filas de memoria |
| `EVENT_DISCARD_MEMORY_CLEANUP_BATCH_SIZE` | `1000` | Máximo de filas eliminadas por ejecución |

El tamaño de las transacciones de eventos se configura mediante `JobExecutionSettings.event_write_batch_size` en `infrastructure/settings/job_execution.py` (100 por defecto), sin override de entorno.

También se puede configurar `not_started` como kind.
No se admite `finished`: la memoria representa descartes, no resultados válidos.
Un override existente en `.env` debe incluir los nuevos kinds para habilitarlos.

La limpieza se ejecuta al comienzo de cada invocación de `run_daily_discovery_job`,
antes de comprobar pases y deportes pendientes. Por eso también corre en
heartbeats sin pases o deportes pendientes en `daily_discovery_log`. El
scheduler programa heartbeats en horarios fijos y reintentos.

**La caducidad depende de la limpieza física.** Una fila con más de tres días
continúa bloqueando hasta que el job la elimine. Con cleanup desactivado no se
limpia ni se ignora por su edad. Al reactivarlo se limpia progresivamente. Cada
invocación procesa como máximo un lote; una cola grande puede necesitar varias
invocaciones de daily discovery. Con memoria desactivada se permite ingerir y no
se registran nuevos descartes; la limpieza mantiene su toggle independiente.

## Transacciones, consultas y concurrencia

`EventRepository.batch_upsert_events` acepta un iterable y hace transacciones
acotadas. Cada lote consulta mappings, eventos, participantes y descartes en
conjunto, escribe referencias y eventos en grupo y confirma una sola vez.
`upsert_event` delega al mismo camino para un solo elemento. El resultado distingue
eventos persistidos, IDs descartados e IDs inválidos.

En results collection, `stale_not_started` depende del estado de la respuesta y
de `on_not_started="delete"`. No compara el `startTimestamp` de esa respuesta con
la hora actual. La selección previa usa `starts_at` de la DB: límites del día
local solicitado, o antigüedades por deporte de 2.5 a 4 horas en la colección
general (3 horas por defecto). Un evento reprogramado al futuro por el proveedor
puede seguir siendo seleccionado por su horario almacenado anterior; esta política
de eliminación no cambia con la ampliación de memoria.

Daily discovery filtra por alcance y memoria antes de normalizar. Procesa y
consume los resultados por lote; las llamadas HTTP y la persistencia de cuotas
quedan fuera de la transacción de eventos. Los helpers secundarios también usan
el repositorio por lotes. No se carga toda la tabla de memoria ni se añade una
consulta de memoria por evento. El resultado del API batch retiene los eventos
que devuelve (O(n)); sus consultas y operaciones intermedias están acotadas por
lote. Los clientes que no necesitan retenerlos pueden consumir lotes como daily.

PostgreSQL usa advisory locks transaccionales estables por identidad, en orden
determinista, tanto al crear como al borrar. La comprobación final de memoria se
hace después del lock. Así se evita que una ingesta concurrente recree el evento
entre la consulta anticipada y el commit. SQLite sirve para pruebas funcionales;
la prueba de concurrencia se ejecuta contra PostgreSQL.

Un descarte con evidencia se omite si cambió la identidad, si el evento fue
actualizado después de la observación o si ya tiene un resultado persistido.
Se registra el conflicto para una evaluación posterior. Los fallos de integridad
o datos dividen el lote para aislar la fila inválida; un fallo de infraestructura
se propaga. Los deadlocks o conflictos de serialización de escritura se reintentan
hasta dos veces. Una operación de varios lotes puede quedar parcialmente confirmada.

El alcance sigue usando `tracked_competitions`: argumento omitido resuelve la
configuración; `None` explícito desactiva el filtro; un conjunto vacío no permite
ninguna competición.

## Logs operativos

Los contadores de escritura se emiten después del commit. `memory_inserted`
cuenta filas realmente devueltas por `INSERT ... ON CONFLICT DO NOTHING RETURNING`;
`memory_existing` cuenta los conflictos de identidad que no insertaron otra fila.
`memory_eligible` identifica los descartes cubiertos por la política y
`deleted_without_memory` las eliminaciones sin registro de memoria. El log incluye
kind, conflictos de eliminación, IDs canónicos y duración del lote.

`admitted_events.py` (usado por Daily y los jobs de competiciones trackeadas)
registra los IDs externos bloqueados antes de normalizar, mientras que Dropping
y Secondary registran los conteos antes de normalizar; el escritor de lotes
registra `blocked_source_event_ids` para la comprobación final dentro de la
transacción. Los lotes y el diccionario `stats` distinguen `events_persisted`,
`events_inserted`, `events_updated` y `events_blocked_by_discard_memory`. El
escritor de lotes usa `blocked_by_discard_memory`; estos bloqueos no son
rechazos por filtros. Daily informa todos los rechazos como `events_filtered`
con `event_filter_reasons` en los lotes y en `stats`, mientras que la auditoría
final emite tablas `Discovery filters` seguidas del `Daily discovery summary`
compacto (`filtered`, `discard_memory`).
`events_inserted` ahora significa exclusivamente eventos nuevos; anteriormente
incluía todos los upserts. `updated` cuenta eventos existentes escritos, aunque
sus valores de negocio no cambien; los contadores reflejan operaciones y no un
conteo global de IDs únicos entre lotes. No se carga la tabla completa ni se
añaden consultas por evento para calcularlos.

## Instalación y validación

Aplicar la migración antes de arrancar procesos con este código:

```powershell
.venv/Scripts/python.exe -m alembic upgrade head
```

La revisión `20261001_01` crea solamente la tabla y su índice por fecha; su padre
es `20260925_01`. El downgrade elimina la memoria y pierde su historial. La
implementación se validó en una DB aislada; no aplica esta migración a producción.

`tests/test_event_discard_memory.py` usa SQLite por defecto. Para verificar locks,
rollback, migración y errores de PostgreSQL, configurar
`DISCARD_TEST_DATABASE_URL` con una base **desechable**: el fixture crea y elimina
las tablas. Nunca usar la DB de la aplicación para ese test.

Una medición local con PostgreSQL 17, 100 eventos nuevos y referencias compartidas
comparó el upsert individual anterior con el batch actual: 802 frente a 9 SELECT,
200 frente a 1 commits y 1107 frente a 14 ejecuciones SQL. El tiempo fue 0.889 s
frente a 0.105 s en esa ejecución. Son medidas de persistencia local, no una
predicción del rendimiento total de discovery ni de las llamadas al proveedor.
