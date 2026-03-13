# ShapeFlux

ShapeFlux es un runtime de sincronización en Rust para aplicaciones con fuente central que necesitan replicación selectiva, deltas deterministas y reanudación duradera.

`ShapeFlux` es el nombre del proyecto/producto. Los nombres internos de crates y binarios (`sync-core`, `sync-server`, `sync-cli`) se mantienen sin cambios.

## Idiomas

[![English](https://img.shields.io/badge/English-README-1f6feb?style=for-the-badge)](./README.md)
[![简体中文](https://img.shields.io/badge/%E7%AE%80%E4%BD%93%E4%B8%AD%E6%96%87-%E8%AF%B4%E6%98%8E-2da44e?style=for-the-badge)](./README.zh-CN.md)
[![日本語](https://img.shields.io/badge/%E6%97%A5%E6%9C%AC%E8%AA%9E-README-d97706?style=for-the-badge)](./README.ja.md)
[![Español](https://img.shields.io/badge/Espa%C3%B1ol-README-b42318?style=for-the-badge)](./README.es.md)

Índice de traducciones: `i18n/languages.md`

## Tabla De Contenidos

- [Por Qué ShapeFlux](#por-qué-shapeflux)
- [Capacidades Principales](#capacidades-principales)
- [Arquitectura De Un Vistazo](#arquitectura-de-un-vistazo)
- [Instalación](#instalación)
- [Inicio Rápido](#inicio-rápido)
- [Ergonomía CLI](#ergonomía-cli)
- [Endpoints HTTP](#endpoints-http)
- [Control De Acceso](#control-de-acceso)
- [Replicación PostgreSQL](#replicación-postgresql)
- [Puertas De Calidad](#puertas-de-calidad)
- [Línea Base De Rendimiento](#línea-base-de-rendimiento)
- [Estructura Del Repositorio](#estructura-del-repositorio)
- [Límites Actuales](#límites-actuales)
- [Flujo De Documentación Y Traducción](#flujo-de-documentación-y-traducción)
- [Contribuir](#contribuir)
- [Licencia](#licencia)

## Por Qué ShapeFlux

ShapeFlux se enfoca en el flujo de sincronización práctico que necesitan los equipos de producto:

- estado autoritativo en el servidor
- replicación acotada por shape (`ShapeSpec`)
- snapshot + entrega incremental de deltas
- historial de eventos reproducible
- reconexión/reanudación basada en checkpoints
- ingestión opcional por replicación lógica de PostgreSQL

Esto ofrece una alternativa a CRDT donde la política central, los controles por tenant y la visibilidad operativa son de primera clase.

## Capacidades Principales

- Pipeline centralizado de mutaciones con hooks de idempotencia y concurrencia optimista
- Diff determinista y consciente de shape
- Abstracción de log de eventos duradero (`jsonl` y `sqlite`)
- Servidor de sincronización WebSocket con endpoints HTTP de estado/control
- Registro de shapes y control de acceso por cliente
- Persistencia del progreso de replicación (LSN + checkpoint local)
- Métricas compatibles con Prometheus y exportación de traces acotada

## Arquitectura De Un Vistazo

1. `sync-core` aplica mutaciones y emite `RecordChange`.
2. `sync-log` persiste eventos `ChangeEnvelope` para replay.
3. `sync-server` entrega snapshots/deltas y persiste checkpoints de clientes.
4. Las rutas opcionales `pg-cdc`/`pg-replication` ingieren cambios externos por fila.

Consulta `docs/mvp-architecture.md` para más detalles.

## Instalación

### Opción A: launcher npm (UX CLI recomendada)

```bash
npm install -g @shapeflux/sflux
sflux --help
```

Notas:

- El flujo actual de npm compila un binario nativo de Rust durante la instalación.
- Si hace falta, omite el build postinstall con `SFLUX_SKIP_BUILD=1`.
- Compila después con `cargo build -p sync-server --bin sflux --release`.

### Opción B: aliases de Cargo (flujo local del repositorio)

Este repositorio incluye aliases en `.cargo/config.toml`:

- `cargo sflux ...` -> ejecuta `sync-server` (binario `sflux`, perfil debug)
- `cargo sflux-release ...` -> ejecuta `sync-server` (binario `sflux`, perfil release)
- `cargo sflux-cli ...` -> ejecuta `sync-cli`

## Inicio Rápido

Ejecuta desde la raíz del repositorio.

1. Ejecuta demos end-to-end:

```bash
cargo sflux-cli demo
cargo sflux-cli demo-log
cargo sflux-cli demo-cdc
```

2. Inicia el servidor con datos demo:

```bash
sflux --demo --status 127.0.0.1:7001
```

3. Verifica salud y observabilidad:

```bash
curl http://127.0.0.1:7001/healthz
curl http://127.0.0.1:7001/readyz
curl http://127.0.0.1:7001/metrics
curl http://127.0.0.1:7001/traces
```

Si lo ejecutas vía Cargo, usa aliases para evitar formas largas de `cargo run -p ... --bin ... --`:

```bash
cargo sflux --demo --status 127.0.0.1:7001
```

## Ergonomía CLI

El namespace principal de flags es `--sflux-*`, con aliases de compatibilidad.

Formas cortas/alias comunes:

- `-d` / `--demo`
- `-s` / `--status`
- `-c` / `--control`
- `-t` / `--token`
- `-a` / `--acl`
- `-e` / `--log`
- `-r` / `--replication`
- `--table`

Ejemplos:

```bash
sflux --demo --status 127.0.0.1:7001
sflux --demo --status 127.0.0.1:7001 --control --token shapeflux-secret
sflux --replication --table public.issues --status 127.0.0.1:7001
```

## Endpoints HTTP

| Endpoint | Purpose |
| --- | --- |
| `GET /healthz` | Liveness |
| `GET /readyz` | Readiness |
| `GET /replication/status` | Replication worker state |
| `GET /metrics` | Prometheus exposition |
| `GET /traces` | Recent trace events |
| `GET /control/summary` | Runtime summary |
| `GET /control/access-control` | Active access-control snapshot |
| `PUT /control/access-control` | Validate + persist + hot-reload config |
| `GET /control/principals` | Registered principal policies |
| `GET /control/shapes` | Registered canonical shapes |
| `GET /control/checkpoints` | Persisted client resume checkpoints |
| `GET /control/events?from=<checkpoint>&limit=<n>` | Replayable events page |

## Control De Acceso

Ejecuta con shapes autoritativos del servidor y políticas por principal:

```bash
sflux --demo --status 127.0.0.1:7001 --acl ./docs/examples/access-control.json
```

Habilita endpoints protegidos del control-plane:

```bash
sflux --demo --status 127.0.0.1:7001 --control --token shapeflux-secret
```

Cuando la autenticación por token está habilitada, `/control/*` acepta:

- `Authorization: Bearer <secret>`
- `X-ShapeFlux-Control-Token: <secret>`

Consulta `docs/access-control.md`.

## Replicación PostgreSQL

Inicia el servidor con worker de replicación:

```bash
sflux \
  --replication \
  --ensure-control-plane \
  --table public.issues \
  --progress ./target/replication-progress.json \
  --status 127.0.0.1:7001
```

Notas operativas:

- El progreso de replicación guarda LSN y checkpoint local.
- El reinicio reanuda desde la última posición persistida.
- El backoff de reconexión se ajusta con `--reconnect-base-ms` y `--reconnect-max-ms`.

## Puertas De Calidad

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-targets --all-features
```

## Línea Base De Rendimiento

Comando de benchmark en release:

```bash
cargo run -p sync-cli --release -- bench --records 50000 --changes 10000 --log-events 1500 --samples 3 --warmup 1
```

Este benchmark sirve como línea base local y señal de regresión, no como SLO universal de producción.

## Estructura Del Repositorio

| Path | Purpose |
| --- | --- |
| `crates/sync-core` | Modelo de dominio, filtros shape, lógica de mutación y réplica |
| `crates/sync-log` | Implementaciones de log de eventos duradero |
| `crates/pg-cdc` | Mapper e ingest de cambios con forma CDC |
| `crates/pg-replication` | Decodificación/bridge de replicación lógica de PostgreSQL |
| `crates/sync-protocol` | Tipos del protocolo wire |
| `apps/sync-cli` | Comandos demo y benchmark |
| `apps/sync-server` | Servidor WebSocket y APIs de estado/control |
| `docs/` | Documentación de arquitectura y access control |

## Límites Actuales

La implementación actual, de forma intencional, no incluye:

- capa multi-nodo de fan-out/sesión distribuida
- compilador de políticas fila/columna
- APIs administrativas mutantes amplias fuera de gestión de access-control

## Flujo De Documentación Y Traducción

Para mantener este README fácil de traducir y convertir:

- El README en inglés es la fuente canónica.
- Las traducciones viven como archivos markdown hermanos (`README.<locale>.md`).
- El estado de idiomas se rastrea en `i18n/languages.md`.
- Usa `i18n/README.template.md` al crear una nueva traducción.

Reglas de traducción:

- Mantener orden de secciones y jerarquía de headings alineados con `README.md`.
- Mantener snippets de comandos sin cambios.
- Localizar texto explicativo, no flags CLI ni paths de API.

## Contribuir

Issues y pull requests son bienvenidos.

Para cambios grandes, abre primero un issue para alinear alcance y diseño.

## Licencia

Doble licencia bajo `MIT OR Apache-2.0`.

Ver:

- `LICENSE`
- `LICENSE-MIT`
- `LICENSE-APACHE`
