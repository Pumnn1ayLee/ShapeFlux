# ShapeFlux Access Control and Shape Registry

## Purpose

The ShapeFlux server can run in an access-controlled mode by passing `--access-control <path>`.
In that mode, the server treats shape definitions as canonical server-owned resources and evaluates every client against a principal policy.

## Config model

- `principals` bind a `client_id` to an optional `tenant_id`, an allowed shape list, and an allowed mutation-table list.
- `shapes` define the canonical `ShapeSpec` for a shape id and an optional per-shape client allow-list.

## Enforcement rules

- `Hello` is rejected when `client_id` is not registered.
- `Subscribe` is rejected when the requested shape id is missing, the incoming shape differs from the registered definition, or the client is not allowed for that shape.
- Tenant-bound principals can only subscribe to shapes with the same `tenant_id`.
- `Mutate` is rejected when the client is not allowed to write the target table.
- Tenant-bound principals can only `Put` into their own tenant and can only `Delete` existing records from their own tenant.

## Runtime management

- Start the server with both `--access-control <path>` and `--control-api` to enable runtime inspection and managed updates.
- When exposing `/control/*` beyond a strictly trusted loopback workflow, also configure `--control-token <secret>` and send either `Authorization: Bearer <secret>` or `X-ShapeFlux-Control-Token: <secret>`.
- `PUT /control/access-control` accepts an `AccessControlConfig` JSON body, validates duplicate principals/shapes, persists the file atomically, hot-reloads authorization decisions for new requests, and revokes active subscriptions that no longer pass authorization.

## Example

See `docs/examples/access-control.json:1`.
