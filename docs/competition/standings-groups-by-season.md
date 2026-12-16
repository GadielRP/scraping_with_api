# Zonas de clasificación por competición y temporada

La [Liga Profesional](https://www.ligaprofesional.ar/notas/institucional/2026/10/29/alternativa-superadora-anual/) fijó para 2027 una tabla de 30 equipos por semestre. Apertura y Clausura empiezan con cero puntos y clasifican a los 16 primeros a octavos después de 15 partidos. La anual suma 30 partidos por club. Se conservan los criterios de desempate existentes mientras no se publique un cambio.

La referencia del perfil es 2027. Las fases regulares de 2025 y 2026 conservan sus dos zonas y sus 16 partidos por semestre, también para el cálculo de promedios. La composición de cada zona se obtiene de SofaScore y se guarda por edición. Los puntos, los desempates y los cupos se calculan con los partidos disponibles al corte.

## Identidad

| Operación | Clave |
| --- | --- |
| Consultar las tablas de SofaScore | `(unique_tournament_id, season_id)` |
| Identificar la competición regular | `(source, source_unique_tournament_id, source_tournament_id)` |
| Publicar un sorteo completo | `(competition_id, season_id)` |
| Buscar la zona de un participante | `(competition_id, season_id, participant_id)` |

El año selecciona los resultados y las reglas de la edición. El cálculo utiliza el `season_id` de cada partido incluso con `--season-year`. Un interzonal suma puntos a dos zonas distintas.

## Muestras comprobadas

Las tres consultas a `/unique-tournament/155/season/{season_id}/standings/total` devolvieron estas tablas de fase regular.

| Torneo | Temporada de SofaScore | `tournament.id` | Forma de los nombres |
| --- | ---: | ---: | --- |
| Apertura 2025 | 70268 | 143625 | Primera LPF 2025, Apertura, Grupo A/B |
| Clausura 2025 | 77826 | 156467 | Group A/B |
| Apertura 2026 | 87913 | 143625 | Apertura, Group A/B |
| Clausura 2026 | 87913 | 156467 | Primera LPF 2026, Clausura, Group A/B |

En 2026 aparecen seis tablas intercaladas. Anual y Promedios comparten el torneo de Apertura. En 2025 esas tablas acompañan a Clausura. Todas indican `type=total` e `isGroup=false`. El adaptador busca el segmento final de grupo en cada nombre tras filtrar por identidad. Los IDs de las tablas y el orden de la respuesta pueden variar.

El año de un archivo de depuración requiere comprobación. La carpeta se genera con la primera tabla que devuelve el proveedor. Por ejemplo, la captura local llamada `argentina_apertura_2025_standings.json` contiene datos de 2026. La importación contrasta los años explícitos, el torneo y los participantes de los partidos locales.

## Flujo

1. [Descubrimiento diario](../../modules/jobs/daily_discovery/pipeline.py) e [ingesta histórica](../../scripts/maintenance/sofascore/sport_seasons_processing.py) sincronizan las ediciones pendientes tras guardar los eventos. [El servicio](../../modules/standings/group_sync.py) hace una petición por familia y temporada fuera de la transacción de eventos. Si falta una fase, se vuelve a consultar cuando se procese de nuevo esa edición.
2. [El adaptador](../../modules/sofascore/standings.py) extrae los identificadores externos de cada zona. [La validación](../../modules/competition/competition_group_memberships.py) usa el tamaño del grupo y el formato de edición de los [perfiles deportivos](../../modules/competition/competition_profiles.py). Para 2025 y 2026 son 30 clubes, dos grupos de 15 y 16 partidos por equipo. La [AFA describe el formato de 2025](https://www.afa.com.ar/Sitio/posts/formato-de-los-torneos-de-lpf-para-2025).
3. [El repositorio](../../infrastructure/persistence/repositories/season_group_repository.py) resuelve los IDs canónicos por proveedor y comprueba que el sorteo incluya a todos los participantes observados. Publica cada fase en una transacción independiente. Una respuesta parcial, un participante duplicado o un ID desconocido dejan intacta la composición anterior.
4. [El calculador](../../modules/standings/calculator.py) consulta las dos zonas mediante `LEFT JOIN` en la misma lectura de partidos que alimenta la clasificación puntual y la serie histórica. Las demás ligas conservan sus catálogos estáticos o su tabla única. Antes de habilitar una nueva edición con grupos, declarar su formato y comprobar la regla de tamaño de grupo.
5. Si un participante observado carece de zona, el corte conserva puntos y posición global. Las posiciones zonales quedan sin resolver con `MISSING_GROUP_MEMBERSHIP` y se omite la asignación de fase. El cálculo anual es independiente. Una tabla anual completa permite descartar campeones externos sin confundirlos con participantes todavía ausentes.

## Operación

Aplicar la migración antes de iniciar los procesos de ingesta. El comando de mantenimiento comprueba los cambios en modo de solo lectura por defecto. Añadir `--apply` para publicar.

```powershell
python -m alembic upgrade head
python -m scripts.maintenance.sofascore.sync_season_groups 70268 155 --apply
python -m scripts.maintenance.sofascore.sync_season_groups 77826 155 --apply
python -m scripts.maintenance.sofascore.sync_season_groups 87913 155 --apply
```

Para importar una muestra, obtenerla con `python -m scripts.development.sofascore.get_standings 87913 155 --save-debug` y pasar la ruta resultante mediante `--input`. Para corregir una composición ya publicada, revisar las diferencias con esa misma muestra y `--tournament-id`. Solo después usar `--apply --replace` junto con el torneo elegido. El proceso de pre-start vacía su caché en cada ejecución.

## Verificación de las ediciones de 2025 y 2026

Se compararon los 960 resultados regulares con las cuatro tablas por fase. Coincidieron las 120 posiciones con sus puntos y los 64 clasificados con los participantes de octavos. El cálculo por año y el cálculo por temporada al mismo corte dieron las mismas filas. En 2025 Godoy Cruz y San Martín de San Juan figuran en B. Racing pasa de A a B entre ediciones y Platense de B a A.

Los 60 totales anuales de puntos coinciden. La tabla anual de 2026 difiere en los puestos 13 y 14. Defensa y Justicia e Independiente empatan con 47 puntos, diferencia +3 y 39 goles a favor. El motor usa las penalizaciones de Fair Play disponibles, 88 y 97 respectivamente, de acuerdo con el orden de criterios de los [artículos 24 y 25 del reglamento](https://assets1.afa.com.ar/2026/BOLETINES/Boletin-Resoluciones-6818---Complementario-01---Reglamento-Torneos-LPF-Primera-2026.pdf#page=29). Esta diferencia queda fuera de los cupos.

Con las finales disponibles, el motor asigna en cada año seis plazas de Libertadores, una de clasificación previa y seis de Sudamericana. La muestra anual de 2025 omite la etiqueta de Libertadores para Estudiantes de La Plata. La [AFA confirma su clasificación como campeón del Clausura](https://www.afa.com.ar/es/posts/estudiantes-se-corono-campeon-del-torneo-clausura-betano). Para reproducir el cálculo de 2025 se necesitan los resultados de las finales de Libertadores, Sudamericana y Copa Argentina, con IDs de SofaScore `14977485`, `14250689` y `14957477` respectivamente. Los cupos sujetos a elegibilidad o a resultados pendientes conservan el estado de proyección que determina el motor.
