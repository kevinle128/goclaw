# GoClaw on K3s (`common-dev`)

Kustomize base for the namespace `goclaw`. Argo CD deploys it from `release/kevin`, path `deploy/k8s`.
The cluster and Argo CD are described in the operator repo `docs/blr-k3s-deploy.md`.

| Workload | Port | Service | Volume (`local-path`, RWO) |
|---|---|---|---|
| `goclaw` (Deployment, `hostNetwork`) | 18790 on the node | none | `goclaw-data` 5 Gi at `/app/data`, `goclaw-workspace` 5 Gi at `/app/workspace` |
| `postgres` (StatefulSet, `pgvector/pgvector:pg18`) | 5432 | `postgres:5432` | `data-postgres-0` 10 Gi at `/var/lib/postgresql` |
| `jaeger` (all-in-one 1.68.0, in-memory) | 4317 (OTLP gRPC), 16686 (UI) | `jaeger:4317`, `:16686` | none |

`goclaw` uses `hostNetwork`, so the Buzz bridge on the node keeps its address `ws://127.0.0.1:18790`.
It has no `hostPort` and no Service. Postgres and Jaeger have no host port. For the Jaeger UI run
`kubectl -n goclaw port-forward svc/jaeger 16686:16686` and open `http://localhost:16686`.
The PVCs carry `Prune=false`, so removing one from Git never deletes data.

## Deploy path

A push to `release/kevin` runs `.github/workflows/deploy-k8s.yml`. It builds the `Dockerfile` for
`linux/amd64` (OTel, embedded UI, Python and Node on; full skills off), pushes
`ghcr.io/kevinle128/goclaw-gateway:<short-sha>` and `:release-kevin`, and commits the new `newTag` in
`kustomization.yaml` with `[skip ci]`. Argo CD syncs the change. A change only under `deploy/k8s/**` or
`docs/**` does not start the build.

The GHCR package `goclaw-gateway` must be public (set it once in the package settings), or the cluster
needs an image pull secret.

## Secret `goclaw-env`

Create it by hand from the OMB Vault (`omb secrets`). Never commit a value. The pod reads all keys with
`envFrom`; Postgres reads `POSTGRES_PASSWORD`.

| Key | Note |
|---|---|
| `GOCLAW_GATEWAY_TOKEN` | required |
| `GOCLAW_ENCRYPTION_KEY` | must equal the key of the old stack, or stored API keys cannot be read |
| `GOCLAW_POSTGRES_DSN` | `postgres://goclaw:<password>@postgres.goclaw.svc.cluster.local:5432/goclaw?sslmode=disable` |
| `POSTGRES_PASSWORD` | same password as in the DSN |
| `GOCLAW_LLM_RATE_LIMIT_MAX_WAIT`, `GOCLAW_LLM_RATE_LIMIT_MAX_TOTAL_WAIT` | optional |
| `GOCLAW_TRACE_VERBOSE` | optional |
| `BITRIX24_*` | optional, copy the keys the old stack has |

Non-secret settings (`GOCLAW_HOST`, `GOCLAW_PORT`, `GOCLAW_CONFIG`, `GOCLAW_SKILLS_DIR`,
`GOCLAW_MCP_ALLOWED_HOSTS`, `GOCLAW_TELEMETRY_*`) are in `goclaw.yaml`.

## Cutover (Komodo to K3s)

Run on the node as root, with `K="k3s kubectl -n goclaw"`. The first image must exist before Argo CD
syncs: run the workflow once (merge to `release/kevin` or `workflow_dispatch`) and wait for its tag commit.

1. Back up on the old stack: `pg_dump -Fc` of the database `goclaw`, and a tar of the volumes
   `goclaw-data` and `goclaw-workspace`.
2. Create the namespace and the Secret `goclaw-env` (table above).
3. Stop the Komodo stack `goclaw` (stop, do not remove; keep the volumes). Port 18790 must be free:
   `ss -ltnp | grep :18790` prints nothing. The `game-db-mcp` stack joins the network of the old
   container; it is stopped or moved first.
4. Start Postgres alone: `$K apply -f deploy/k8s/postgres.yaml`; wait until `postgres-0` is Ready.
5. Restore the database: `$K exec -i postgres-0 -- pg_restore -U goclaw -d goclaw --no-owner < goclaw.dump`.
6. Create the PVCs: `$K apply -f deploy/k8s/goclaw.yaml`, then scale to 0 at once
   (`$K scale deploy/goclaw --replicas=0`) so no pod starts on empty data. Copy the old volumes into the
   PVC folders and keep the owner (uid 1000), for example
   `cp -a /var/lib/docker/volumes/goclaw-data/_data/. /var/lib/rancher/k3s/storage/pvc-*_goclaw_goclaw-data/`
   and the same for `goclaw-workspace`.
7. Register the Argo CD app with auto-sync on: `kubectl apply -f deploy/k8s/argocd-application.yaml`.
   Argo CD sets the replica count back to 1 (self-heal).
8. Start `game-db-mcp` again (it now reaches goclaw through the node, not the old network).

## Check list

- Argo CD app `goclaw` is Healthy and Synced; pods `goclaw`, `postgres-0`, `jaeger` are Ready.
- `curl -fsS http://127.0.0.1:18790/health` on the node answers `{"status":"ok",...}`.
- The Buzz bridge connects: restart `buzz-goclaw.service` and send one message.
- The dashboard at `http://<node>:18790` shows the agents and the data of the old stack.
- A stdio MCP server (`npx` or `uvx`) starts; a `game-db-mcp` tool call works.
- Jaeger shows traces of the service `goclaw-gateway` (port-forward).
- A merge to `release/kevin` changes `newTag` and the pod runs the new image.

## Rollback

1. Pause Argo CD: `argocd app set goclaw --sync-policy none` (or revert the Git change).
2. `$K scale deploy/goclaw --replicas=0`; wait until `ss -ltnp | grep :18790` prints nothing.
3. Start the Komodo stack `goclaw` with its original volumes (`deploy/komodo/compose.override.yml` stays for this).
   Data written on K3s after the cutover is not in the old volumes.
