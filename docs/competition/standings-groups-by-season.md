# Zonas, conferencias, ligas y divisiones por temporada

La pertenencia de los clubes se guarda por identificador de participante, competición y temporada de SofaScore. El perfil de la edición determina qué tabla se publica, cómo se ordena y cuántos equipos clasifican. Un cambio de nombre de un equipo no requiere editar el perfil.

## Primera División argentina

La [Liga Profesional](https://www.ligaprofesional.ar/notas/institucional/2026/10/29/alternativa-superadora-anual/) fijó para 2027 una tabla de 30 equipos por semestre. Apertura y Clausura empiezan con cero puntos y clasifican a los 16 primeros a octavos después de 15 partidos. La anual suma 30 partidos por club. Se conservan los criterios de desempate existentes mientras no se publique un cambio.

La referencia del perfil es 2027. Las fases regulares de 2025 y 2026 conservan sus dos zonas y sus 16 partidos por semestre, también para el cálculo de promedios. La composición de cada zona se obtiene de SofaScore y se guarda por edición. Los puntos, los desempates y los cupos se calculan con los partidos disponibles al corte.

## Identidad

| Operación | Clave |
| --- | --- |
| Consultar las tablas de SofaScore | `(unique_tournament_id, season_id)` |
| Identificar la competición regular | `(source, source_unique_tournament_id, source_tournament_id)` |
| Publicar un sorteo completo | `(competition_id, season_id)` |
| Buscar el grupo y la división de un participante | `(competition_id, season_id, participant_id)` |

El año selecciona los resultados y las reglas de la edición. El cálculo utiliza el `season_id` de cada partido incluso con `--season-year`. Un interzonal suma puntos a dos zonas distintas.

## Vigencia de los formatos

En `edition_standings_formats`, cada valor de `effective_from` indica el primer año deportivo al que aplica una revisión. La revisión sigue vigente hasta el siguiente cambio. El año se lee de `seasons.year`, independientemente del reloj del servidor. Por ejemplo, la NHL usa 82 partidos por equipo en 2025 y 84 desde 2026.

Cada revisión enumera sus fases completas. Una fase omitida en la revisión siguiente deja de estar configurada, como los grupos posteriores a la fase regular de la PFL de 2025. Si falta el año, es anterior a la primera revisión o falta la fase, el formato queda en `UNKNOWN`. Observar más participantes de los previstos produce `INCOMPATIBLE`.

El perfil declara en `group_structure` los tamaños por grupo y, si hay divisiones, un tamaño común o tamaños por nombre. El validador comprueba la composición recibida sin consultar los cupos de playoffs. Cambiar el formato deportivo requiere actualizar el perfil. La pertenencia de cada club se obtiene de nuevo para cada temporada.

## Muestras argentinas comprobadas

Las tres consultas a `/unique-tournament/155/season/{season_id}/standings/total` devolvieron estas tablas de fase regular.

| Torneo | Temporada de SofaScore | `tournament.id` | Forma de los nombres |
| --- | ---: | ---: | --- |
| Apertura 2025 | 70268 | 143625 | Primera LPF 2025, Apertura, Grupo A/B |
| Clausura 2025 | 77826 | 156467 | Group A/B |
| Apertura 2026 | 87913 | 143625 | Apertura, Group A/B |
| Clausura 2026 | 87913 | 156467 | Primera LPF 2026, Clausura, Group A/B |

En 2026 aparecen seis tablas intercaladas. Anual y Promedios comparten el torneo de Apertura. En 2025 esas tablas acompañan a Clausura. Todas indican `type=total` e `isGroup=false`. El adaptador busca el segmento final de grupo en cada nombre tras filtrar por identidad. Los IDs de las tablas y el orden de la respuesta pueden variar.

El año de un archivo de depuración requiere comprobación. La carpeta se genera con la primera tabla que devuelve el proveedor. Por ejemplo, la captura local llamada `argentina_apertura_2025_standings.json` contiene datos de 2026. La importación contrasta los años explícitos, el torneo y los participantes de los partidos locales.

## Competiciones con conferencias y divisiones

La migración `20261215_02` añade `division_name` a `competition_season_group_memberships`. Cada participante tiene una sola fila por competición y temporada. La columna `group_name` contiene su zona, conferencia o liga. La división es opcional según el formato.

| Competición | Tabla publicada | Uso de la división | Ejemplo de temporada y familia de SofaScore |
| --- | --- | --- | --- |
| NBA | Conferencia | Desempates | `100772 132` |
| MLB | Liga | Ganadores de división, comodines y desempates | `84695 11205` |
| NFL | Conferencia | Cabezas de serie, comodines y desempates | `94366 9464` |
| NHL | Conferencia | Tres primeros por división y comodines por conferencia | `98450 234` |
| MLS | Conferencia | Sin divisiones | `86668 242` |
| AHL | División | Cuota por división y desempate por conferencia | `98206 844` |

En la NBA, los partidos que cuentan para la fase regular pueden pertenecer a la temporada de la Copa. La sincronización identifica los demás IDs con partidos regulares de la misma competición y año. Publica las conferencias y divisiones de la liga para todos esos IDs en una transacción. Si se inicia desde la Copa, busca las tablas de la liga. Los grupos de Copa quedan excluidos.

La AHL conserva los tamaños y cupos de cada edición. En [2025/26](https://theahl.com/news/ahl-90th-season-opens) clasificaron seis de ocho equipos de Atlantic y cinco de siete de North. En [2026/27](https://theahl.com/news/ahl-begins-its-91st-season-tonight) corresponden cinco de siete a Atlantic y seis de ocho a North. El participante de SofaScore `45158` aparece en Atlantic en la primera edición y en North en la segunda.

## Flujo

1. Al terminar cada pasada del [descubrimiento diario](../../modules/jobs/daily_discovery/pipeline.py), [el servicio](../../modules/standings/group_sync.py) busca las ediciones regulares almacenadas sin asignaciones que ya tienen un partido jugado o uno que empieza en los próximos 14 días, aunque la pasada no haya incorporado eventos nuevos. Agrupa las consultas por familia y temporada fuera de la transacción de eventos. Si falla una temporada, continúa con las demás y la vuelve a intentar en otra pasada. La [ingesta histórica](../../scripts/maintenance/sofascore/sport_seasons_processing.py) sigue consultando solo la temporada procesada.
2. [El adaptador](../../modules/sofascore/standings.py) extrae los identificadores externos de cada zona. [La validación](../../modules/competition/competition_group_memberships.py) usa el tamaño del grupo y el formato de edición de los [perfiles deportivos](../../modules/competition/competition_profiles.py). Para 2025 y 2026 son 30 clubes, dos grupos de 15 y 16 partidos por equipo. La [AFA describe el formato de 2025](https://www.afa.com.ar/Sitio/posts/formato-de-los-torneos-de-lpf-para-2025).
3. [El repositorio](../../infrastructure/persistence/repositories/season_group_repository.py) resuelve los IDs canónicos por proveedor y comprueba que el sorteo incluya a todos los participantes observados. Publica cada fase en una transacción independiente. Una respuesta parcial, un participante duplicado o un ID desconocido dejan intacta la composición anterior.
4. [El calculador](../../modules/standings/calculator.py) obtiene grupo y división de ambos participantes mediante `LEFT JOIN` al leer los partidos. La clasificación puntual, la serie histórica, los desempates, las plazas y los límites competitivos utilizan esos mismos datos. Las competiciones de tabla única omiten la consulta de grupos.
5. Si falta una pertenencia obligatoria o hay datos contradictorios, el corte conserva puntos y calcula la posición global con los criterios disponibles. Las posiciones por grupo quedan sin resolver con `MISSING_GROUP_MEMBERSHIP`. El cálculo anual argentino es independiente. Una tabla anual completa permite descartar campeones externos sin confundirlos con participantes todavía ausentes.

## Operación

Docker Compose ejecuta `sync-groups` después de Alembic. La aplicación espera a que termine la sincronización y puede arrancar aunque esta falle. Una migración fallida sigue impidiendo el arranque. Ver el [procedimiento de despliegue y reintento](../operations/database_migration_deployment.md).

Fuera de Compose, después de restaurar una copia o migrar una base con partidos históricos, comprobar las asignaciones pendientes. Alembic crea la estructura y el comando de mantenimiento obtiene los grupos del proveedor. La primera comprobación es de solo lectura. La última debe indicar cero temporadas pendientes. Las temporadas que empiezan en más de 14 días no se cuentan ni se consultan, porque SofaScore puede no haber publicado sus grupos.

```powershell
python -m alembic upgrade head
python -m scripts.maintenance.sofascore.sync_season_groups --all-pending
python -m scripts.maintenance.sofascore.sync_season_groups --all-pending --apply
python -m scripts.maintenance.sofascore.sync_season_groups --all-pending
```

Para cargar una temporada específica, usar sus dos IDs de SofaScore.

```powershell
python -m scripts.maintenance.sofascore.sync_season_groups 70268 155 --apply
python -m scripts.maintenance.sofascore.sync_season_groups 77826 155 --apply
python -m scripts.maintenance.sofascore.sync_season_groups 87913 155 --apply
python -m scripts.maintenance.sofascore.sync_season_groups 100772 132 --apply
```

En la NBA basta con el ID de la fase regular para cada año si los partidos de la Copa ya están cargados. Comprobar primero sin `--apply`. Una respuesta válida debe cubrir a todos los equipos observados. Las divisiones tienen que cubrir exactamente el mismo conjunto de participantes que las conferencias o ligas, y cada división debe estar contenida en una sola de ellas.

Para importar una muestra, obtenerla con `python -m scripts.development.sofascore.get_standings 87913 155 --save-debug` y pasar la ruta resultante mediante `--input`. Para corregir una composición ya publicada, revisar las diferencias con esa misma muestra y `--tournament-id`. Solo después usar `--apply --replace` junto con el torneo elegido. El proceso de pre-start vacía su caché en cada ejecución.

## Verificación de las ediciones de 2025 y 2026

Se compararon los 960 resultados regulares con las cuatro tablas por fase. Coincidieron las 120 posiciones con sus puntos y los 64 clasificados con los participantes de octavos. El cálculo por año y el cálculo por temporada al mismo corte dieron las mismas filas. En 2025 Godoy Cruz y San Martín de San Juan figuran en B. Racing pasa de A a B entre ediciones y Platense de B a A.

Los 60 totales anuales de puntos coinciden. La tabla anual de 2026 difiere en los puestos 13 y 14. Defensa y Justicia e Independiente empatan con 47 puntos, diferencia +3 y 39 goles a favor. El motor usa las penalizaciones de Fair Play disponibles, 88 y 97 respectivamente, de acuerdo con el orden de criterios de los [artículos 24 y 25 del reglamento](https://assets1.afa.com.ar/2026/BOLETINES/Boletin-Resoluciones-6818---Complementario-01---Reglamento-Torneos-LPF-Primera-2026.pdf#page=29). Esta diferencia queda fuera de los cupos.

Con las finales disponibles, el motor asigna en cada año seis plazas de Libertadores, una de clasificación previa y seis de Sudamericana. La muestra anual de 2025 omite la etiqueta de Libertadores para Estudiantes de La Plata. La [AFA confirma su clasificación como campeón del Clausura](https://www.afa.com.ar/es/posts/estudiantes-se-corono-campeon-del-torneo-clausura-betano). Para reproducir el cálculo de 2025 se necesitan los resultados de las finales de Libertadores, Sudamericana y Copa Argentina, con IDs de SofaScore `14977485`, `14250689` y `14957477` respectivamente. Los cupos sujetos a elegibilidad o a resultados pendientes conservan el estado de proyección que determina el motor.
