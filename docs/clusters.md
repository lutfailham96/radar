# Cluster fleet

How Radar serves more than one cluster at once: every cluster it serves has its own connection, admission and caches, and a request selects the cluster it is about.

The active kubeconfig context stays the **default slot**. It is what a request that names no cluster gets, so single-cluster behaviour is unchanged.

## Slots

A *cluster slot* owns everything the single-cluster build kept in package-level state: the serving connection, its admission ID, the published `ConnectionStatus`, the runtime-auth recovery debt, and the installed candidate whose caches initialize.

- `key` is the name requests select the slot with. The default slot's key is `""`.
- The slot a `Connection` was built for is recorded on the connection (`Connection.slot`); a candidate built for one slot is refused by another, because its clients were prepared for its own cluster.
- Admission IDs come from one process-wide counter (`<bootNonce>-<n>`), so an ID from one cluster can never name another's connection.
- Slot keys are unique process-wide. A request naming an unregistered key is refused with 404 `unknown_cluster` before any Kubernetes work.

The default slot keeps its state in the package variables it always had (`serving`, `connectionStatus`, `admissionsClosed`, …) and every `clusterSlot` accessor routes to them for it, so the single-cluster paths, their fixtures and their tests keep their exact storage.

## Per-request binding

- `X-Radar-Cluster: <key>` (or `?cluster=<key>` on a WebSocket URL, where a browser cannot set headers) names the cluster a request is about.
- `bindRequestConnection` in `internal/server/connection_binding.go` pins the request to that slot's serving connection; the handler then reads through `BoundOrCurrent` as before.
- `admitConnection`/`admitWrite` capture the named slot, so a write is bound to the cluster the caller is showing. A named cluster with nothing serving is refused with 503 `cluster_unavailable`.
- `StillBound`, `Admission.APIUnreachable` and `cacheIsCurrent`/`permissionStateIsCurrent` compare against the connection's own slot, so retiring one cluster never invalidates another's bound requests.

## HTTP API

- `GET /api/clusters` — every slot, the default first, with its status.
- `POST /api/clusters/{key}` — attach a kubeconfig context as a new slot (`{"context": "<name>"}`). The active cluster is untouched: it keeps serving while the new slot initializes.
- `DELETE /api/clusters/{key}` — retire and close a slot. The default slot is switched, not detached.

`/api/clusters` is a connection-lifecycle route, like `/api/connection`: it reports or changes connection state and must not stay pinned to the connection it replaced.

## Limits (documented, not implemented)

- **Timeline.** The timeline store stays one process-global store keyed by cluster context; a fleet slot captures no timeline binding rather than retiring the default cluster's store on close. Fleet events are not recorded until the store is per-slot.
- **UI.** No fleet picker yet: the API and the header are the contract the UI will use.
- **Integrations.** Traffic, Argo CD, Prometheus, cost and Agent Substrate remain one integration set, swapped on the default slot's admission. A fleet slot does not swap them.
- **Namespace scope.** A fleet slot starts from the saved namespace scope preference of its context and does not write the default slot's scope.
- **In-cluster.** Radar running in-cluster cannot attach clusters (no kubeconfig contexts), same as it cannot switch contexts.
