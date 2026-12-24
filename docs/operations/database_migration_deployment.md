# Despliegue de migraciones y permisos de PostgreSQL

`docker compose up -d --build` ejecuta `alembic upgrade head` en el servicio
`migrate`. Después, `sync-groups` usa el rol de aplicación para publicar las
asignaciones pendientes de temporadas con partidos jugados o que empiezan en
los próximos 14 días. Solo consulta SofaScore si faltan grupos. La aplicación exige que `migrate` termine con éxito y espera
a que termine `sync-groups`. Si la sincronización falla, Compose avisa y permite
el arranque de `app`. Las ediciones pendientes pueden seguir sin clasificación.
Revisar `docker compose logs sync-groups` y, una vez corregida la causa, ejecutar
`docker compose run --rm --no-deps sync-groups` con la base ya migrada.
Se conservan los grupos ya publicados.

Fuera de Compose, después de restaurar una copia y ejecutar `alembic upgrade head`,
ejecutar `python -m scripts.maintenance.sofascore.sync_season_groups --all-pending --apply`.
La [guía de grupos](../competition/standings-groups-by-season.md) explica cómo usar capturas.

El proceso de la aplicación verifica que
`alembic_version` coincida con los scripts incluidos en la imagen y no crea
tablas ni vistas en PostgreSQL. Si la revisión esperada no se puede resolver,
el arranque falla.

La revisión `20260919_02` instala las vistas de reporte y sus índices, concede
DML al rol de aplicación indicado por `APP_DB_ROLE`, revoca las escrituras sobre
`alembic_version` y configura permisos para tablas futuras. La revisión
`20261003_01` reemplaza la antigua función de refresco por
`public.refresh_reporting_view(text)` (propiedad del rol que ejecuta Alembic) y
la tabla `reporting_refresh_state`; concede `EXECUTE` sobre
`public.refresh_reporting_view(text)` y DML sobre `reporting_refresh_state` a
`APP_DB_ROLE`, y el refresco periódico invoca esa función.
La revisión `20260919_03` restaura la clave foránea de
`event_source_mappings.event_id` con `ON DELETE CASCADE`. Si hay mappings
huérfanos, la migración se detiene y comunica su cantidad para revisión; no
elimina esos datos automáticamente.

## Preparar el rol de aplicación en una instalación existente

Crear el rol **antes** de ejecutar `docker compose up`, como administrador de
PostgreSQL. Sustituir la contraseña según el despliegue:

```sql
CREATE ROLE sofascore_app LOGIN PASSWORD 'use_a_unique_secret';
```

El rol `sofascore_app` no debe ser propietario de tablas, vistas ni del esquema,
ni recibir `CREATE` sobre `public`. Configurar en `.env`:

```dotenv
APP_DB_ROLE=sofascore_app
APP_DATABASE_URL=postgresql+psycopg://sofascore_app:use_a_unique_secret@postgres:5432/sofascore_odds
```

El servicio `migrate` usa `POSTGRES_USER`/`POSTGRES_PASSWORD`; `app` usa
`APP_DATABASE_URL`. Si las revisiones `20260919_02` y `20261003_01` ya se habían
aplicado antes de crear el rol de aplicación, ejecutar manualmente los `GRANT`
equivalentes (DML sobre tablas/secuencias, DML sobre `reporting_refresh_state` y
`GRANT EXECUTE ON FUNCTION public.refresh_reporting_view(text)`). Si la base
todavía no tiene `alembic_version`, verificar
primero que coincide con el esquema histórico y aplicar la revisión base
`alembic stamp 20260918_00` antes de ejecutar `up`. La revisión base no crea
tablas en una base vacía.

## Procedencia de configuración de competición

La revisión `20261029_01` renombró `competitions.league_config_source` a `competition_config_source` sin modificar sus valores. Posteriormente, `20261209_01_drop_competition_format_columns.py` eliminó `competition_config_source` junto con el resto de columnas legadas de formato (`number_of_teams`, `total_regular_season_games`, `standings_grouping`, `has_standings_source_endpoint`); `modules/competition/competition_profiles.py` es ahora la única fuente de configuración deportiva. Las evaluaciones JSON históricas no se reescriben.
