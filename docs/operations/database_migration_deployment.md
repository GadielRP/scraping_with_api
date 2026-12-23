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

La revisión `20260919_02` instala las vistas de reporte, sus índices y la
función `public.refresh_reporting_views()`; el refresco periódico invoca esa
función. La función pertenece al rol que ejecuta Alembic. La misma revisión
concede DML y `EXECUTE` al rol de aplicación indicado por `APP_DB_ROLE`, revoca
las escrituras sobre `alembic_version` y configura permisos para tablas futuras.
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
`APP_DATABASE_URL`. Si la revisión `20260919_02` ya se había aplicado antes de
crear el rol de aplicación, ejecutar manualmente los `GRANT` equivalentes de
esa revisión. Si la base todavía no tiene `alembic_version`, verificar
primero que coincide con el esquema histórico y aplicar la revisión base
`alembic stamp 20260918_00` antes de ejecutar `up`. La revisión base no crea
tablas en una base vacía.

## Procedencia de configuración de competición

La revisión `20261029_01` renombra `competitions.league_config_source` a `competition_config_source`. No copia filas ni modifica sus valores. El código nuevo requiere la revisión aplicada; el downgrade restaura el nombre anterior. Las evaluaciones JSON históricas no se reescriben.
