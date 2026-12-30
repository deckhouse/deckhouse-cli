# `d8 system` - Platform Operations

`d8 system` is the cluster-side operations subtree of the Deckhouse CLI. Where `d8 mirror` and `d8 cr` work against registries, `d8 system` talks to a **running** Deckhouse Kubernetes Platform (DKP) cluster: it reads and edits bootstrap configuration, drives the module lifecycle (enable/disable, maintenance, release approvals), triggers package-repository scans, dumps the controller's reconciliation queues, streams controller logs, and packages a full debug archive.

It is aimed at cluster administrators and SREs operating a live DKP installation. Every subcommand authenticates with the standard kubeconfig, so it works anywhere `kubectl` does.

© Flant JSC 2025

---

## Table of contents

- [Command map](#command-map)
- [Global flags](#global-flags)
- [How `d8 system` reaches the cluster](#how-d8-system-reaches-the-cluster)
- [Configuration: `get` and `edit`](#configuration-get-and-edit)
- [Modules: `module`](#modules-module)
- [Packages: `package`](#packages-package)
- [DKP licensing](#dkp-licensing)
- [Module convergence](#module-convergence)
- [Queues: `queue`](#queues-queue)
- [Logs: `logs`](#logs-logs)
- [Debug archive: `collect-debug-info`](#debug-archive-collect-debug-info)
- [Runtime API: `api` (hidden)](#runtime-api-api-hidden)
- [Examples](#examples)
- [Behavior and safety notes](#behavior-and-safety-notes)

---

## Command map

```
d8 system  (aliases: s, p, platform)
├── get                                 Read bootstrap configuration Secrets (kube-system)
│   ├── cluster-configuration
│   ├── provider-cluster-configuration
│   └── static-cluster-configuration
├── edit                                Edit those Secrets in $EDITOR and patch them back
│   ├── cluster-configuration
│   ├── provider-cluster-configuration
│   └── static-cluster-configuration
├── module                              Operate DKP modules
│   ├── list                            List enabled modules
│   ├── enable  <module>                Set spec.enabled=true
│   ├── disable <module>                Set spec.enabled=false
│   ├── maintenance enable|disable <module>   Toggle spec.maintenance
│   ├── approve   <module> <version>    Approve the next module update
│   ├── apply-now <module> <version>    Skip module update windows
│   ├── values    <module>             Dump the module's computed hook values
│   └── snapshots <module>             Dump the module's hook snapshots
├── package                             Operate DKP packages
│   └── scan <repository-name>          Create a PackageRepositoryOperation scan task
├── licenses [--keys]                   Show effective license or installed keys
│   ├── request [-o FILE|DIR]           Export the cluster registration request
│   ├── add (-f FILE | JWT)             Install a license key
│   ├── nodes                           Show node allocation
│   └── remove NAME                     Delete a ClusterLicense
├── converge                            Show the Module v2 convergence tree (optionally watch)
├── queue                               Dump the controller reconciliation queues
│   ├── list                            Dump all queues (optionally watch)
│   └── main                            Dump the main queue on classic clusters
├── logs                                Stream deckhouse-controller logs
├── collect-debug-info                  Save a gzipped debug archive
│   └── virtualization                  Save a d8-virtualization-only debug tarball
└── api  (hidden)                       Query the controller runtime API (/api/v1, Module v2)
    ├── healthz | readyz | endpoints | metrics
    ├── pprof <name>                    Fetch a /debug/pprof profile
    ├── get <path>                      GET any route as is
    ├── queues dump                     Task queues
    ├── scheduler dump                  Scheduler nodes
    ├── requirements dump               Values for the release requirement checks
    └── packages dump | global dump | render <name> | snapshots <name>
```

The `s` alias is the recommended short form (`d8 s module list`). `p` and `platform` are legacy aliases kept for backward compatibility with older documentation.

> **Availability:** the built-in `system` command documented here is registered only when no plugin named `system` is installed. When one is, `d8 system` is served by that plugin instead and the exact surface may differ. Check with `d8 dist plugins list`; `d8 dist plugins remove system` restores the built-in.

---

## Global flags

These persistent flags are declared on `d8 system` and inherited by **every** subcommand below. There are no other cluster-wide flags for this subtree.

| Flag | Short | Type | Default | Description |
|---|---|---|---|---|
| `--kubeconfig` | `-k` | string | `$KUBECONFIG`, else the OS-default kubeconfig (e.g. `~/.kube/config`) | Path to the kubeconfig file. Supports the OS path-list form (e.g. colon-separated on Linux/macOS). |
| `--context` | | string | current-context of the kubeconfig | Name of the kubeconfig context to use. |

Before any subcommand runs, `d8 system` validates that `--kubeconfig` points at an **existing regular file** and fails fast otherwise (`Invalid --kubeconfig: ...`). It does not validate connectivity at this stage - that surfaces when the subcommand actually calls the cluster.

---

## How `d8 system` reaches the cluster

Commands in this subtree use one of five access paths. Knowing which a command uses explains its prerequisites and its failure modes.

1. **Direct Kubernetes API.** The command reads or writes a specific resource through the API server using your kubeconfig credentials. Used by `get`/`edit` (Secrets in `kube-system`), `module list` (`Module` on Module v2), `module enable`/`disable`/`maintenance` (`Module` or legacy `ModuleConfig`), `module approve`/`apply-now` (`Module` or legacy `ModuleRelease`), and `package scan` (`PackageRepositoryOperation`). Requires the corresponding RBAC permissions (`get`, `list`, `patch` or `create`).

2. **Exec into the Deckhouse leader pod.** `module values` and `module snapshots` query the leader in `d8-system` (`app=deckhouse,leader=true`) through `curl` in the `deckhouse` container. On classic, these commands, `module list` and the default `queue main` and `queue list` use `DEBUG_UNIX_SOCKET`. The Deployment sets it to `/tmp/shell-operator-debug.socket`. If unset, the default is `/var/run/shell-operator/debug.socket`. On Module v2, `module values`, `module snapshots` and `api packages` use the private socket `/tmp/deckhouse-debug.socket`. Both sockets work with either value of `enableProtectedControllerAPI`. These commands require `list` on `pods` and `create` on `pods/exec` in `d8-system`. `collect-debug-info` also runs diagnostic commands inside the controller.

3. **Port-forward to the Deckhouse leader pod.** On classic clusters, `queue list`/`main` with `--http` send the HTTP request to the TCP listener of the same self-API at `127.0.0.1:9652` themselves, over the API server's `pods/portforward` subresource (WebSockets, falling back to SPDY, like kubectl), so nothing has to run inside the container. This path needs RBAC to `create pods/portforward` in `d8-system` instead of `pods/exec`; with user-authz that is the separate `portForwarding` switch, while exec comes with the `PrivilegedUser` level. The leader pod is found the same way as for exec. This path works only with an unprotected controller API. With `enableProtectedControllerAPI` the controller does not serve the self-API over plain HTTP on loopback, so when the `deckhouse` container has `DECKHOUSE_ENABLE_PROTECTED_CONTROLLER_API=true` the command fails before opening the tunnel and points to the default exec mode. `pods/proxy` cannot replace it: the self-API listens on loopback only, and the kube-rbac-proxy that publishes it on port 4204 never receives your token, because the API server drops the `Authorization` header before proxying.

4. **Pod log stream.** `logs` reads the leader pod's `deckhouse` container log through the Kubernetes log API (not an exec).

5. **Controller runtime API.** `converge`, Module v2 `queue list` and the public `api` commands use `pods/proxy` or HTTPS with the current kubeconfig identity, depending on the selected pod. See [runtime API access](#runtime-api-api-hidden) for connectivity and permissions.

---

## Configuration: `get` and `edit`

`get` and `edit` operate on the three DKP bootstrap-configuration Secrets stored in the `kube-system` namespace. Both the namespace and the Secret/data-key names are fixed - there is no flag to point them elsewhere.

| Subcommand | Secret (`kube-system`) | Data key |
|---|---|---|
| `cluster-configuration` | `d8-cluster-configuration` | `cluster-configuration.yaml` |
| `provider-cluster-configuration` | `d8-provider-cluster-configuration` | `cloud-provider-cluster-configuration.yaml` |
| `static-cluster-configuration` | `d8-static-cluster-configuration` | `static-cluster-configuration.yaml` |

Note that the provider key is `cloud-provider-cluster-configuration.yaml`, which does not match the Secret-name stem.

### `d8 system get <config>`

Reads the Secret and prints the decoded YAML to stdout verbatim - no re-formatting, no highlighting, no filtering. Pipe it into `yq`/`grep` to slice it. This is read-only; it makes no cluster changes and writes no files. Neither positional args nor local flags apply.

### `d8 system edit <config>`

Dumps the decoded YAML into a temporary file, opens it in your editor, and - **only if the content changed** - base64-encodes the result and patches it straight back onto the live Secret with a JSON merge patch.

| Flag | Short | Type | Default | Description |
|---|---|---|---|---|
| `--editor` | `-e` | string | `$EDITOR`, else `vi` | Editor to launch. |

Behavior worth knowing before you use it:

- Change detection is a SHA-256 comparison of the file bytes. Identical content prints `Configurations are equal. Nothing to update.` and makes no API call; a real change prints `Secret updated successfully`.
- There is **no YAML or schema validation and no diff/confirmation prompt.** Whatever you save is written to the live Secret as-is, taking effect immediately. Malformed YAML will be stored unchanged.
- If the editor exits non-zero the command aborts before patching, so quitting your editor with an error is a safe way to cancel.
- The temporary file holds plaintext cluster configuration while you edit; it is removed on exit. Requires RBAC to get and patch the named Secret in `kube-system`.

---

## Modules: `module`

The CLI discovers whether the API server serves `modules` at `deckhouse.io/v1beta1`. The global `moduleV2Enabled` setting controls this in Deckhouse. The presence of package CRDs or a `v1alpha1` Module alone does not identify the active controller. On any discovery or Module v2 operation error, the CLI retries the operation once using the legacy API, including after a failed write, a missing Module, an authorization error or a conflict. State-changing commands warn on stderr before retrying. If both attempts fail, the error includes both causes. A successful legacy write may have no effect on a migrated module because Deckhouse mirrors its configuration from Module.

With Module v2, state changes require `get` and `patch` on cluster-scoped Modules. Creating a Module needs `create`. Listing modules and completing module names need `list`. The controller builds the update plan from ModulePackage and ModulePackageVersion objects in the selected PackageRepository. The CLI reads that plan without changing the catalog.

The debug archive includes repository scan summaries, package channels and version metadata on v2 clusters. Repository credentials are omitted. Treat `deckhouse-module-configs.json` as sensitive because it contains module settings. Use `--exclude deckhouse-module-configs` to omit that entry.

Output convention across the group: lines reporting an **applied change** go to **stdout**; "already in that state" notices, warnings, and errors go to **stderr**. Message prefixes are colorized - `[INFO]` green, `[WARN]` yellow, `[ERROR]` red.

### `d8 system module list`

Returns an alphabetically sorted `enabledModules` array. On Module v2, the CLI lists `Module` resources directly through the Kubernetes API and selects those with `status.enabled: true`, excluding `global`. On classic clusters and during legacy fallback, it queries the leader pod's debug endpoint.

| Flag | Short | Type | Default | Description |
|---|---|---|---|---|
| `--output` | `-o` | string | `yaml` | Output format: `yaml` or `json`. |

### `d8 system module enable <module>` / `disable <module>`

Sets `spec.enabled` on the existing Module or legacy ModuleConfig.

- On Module v2, create a missing module with `d8 system module enable <module> --package-version <version> [--package-repository <repository>]`. Use the version as published in ModulePackageVersion. These flags never replace an existing Module. On fallback the CLI warns that ModuleConfig supports only the enabled state for this operation. The requested package version and repository are not applied.

- On legacy clusters, if the `ModuleConfig` does not exist, **both** commands create it with the corresponding `spec.enabled` value - `disable` on an unknown module does not error, it creates a disabled config.
- If the module is already in the requested state, the command reports it on stderr and makes no change.
- `enable` has a dedicated hint path: when the admission webhook rejects a module as experimental, it prints a ready-to-run `kubectl patch` that sets `allowExperimentalModules: true` on the `deckhouse` Module or ModuleConfig, then exits with an error.

### `d8 system module maintenance enable|disable <module>`

Toggles maintenance mode by setting or clearing `spec.maintenance` on the Module or legacy ModuleConfig. While maintenance is on, Deckhouse stops reconciling that module's resources, which lets you hand-edit them.

- `enable` sets `spec.maintenance: "NoResourceReconciliation"`; `disable` removes the field (restoring normal reconciliation).
- The resource must exist. On legacy clusters, if the ModuleConfig is missing the command prints `[ERROR] ModuleConfig '<name>' does not exist.` and points you at `d8 system module enable <name>` first.

### `d8 system module approve <module> <version>`

On Module v2, selects the first version in `status.update.plan` by patching `spec.packageVersion`. The v2 path rejects skipped steps and requires the current upgrade to finish before accepting another approval. The command accepts versions with or without the leading `v`. Both update commands use the resource version read with the plan, so a concurrent change causes a conflict. The legacy fallback uses the requested ModuleRelease name.

On legacy clusters, approves a pending `ModuleRelease` for a module whose update policy is **Manual**, by adding the annotation `modules.deckhouse.io/approved="true"`. Requires exactly two arguments; a missing `v` prefix on the version is added automatically (`0.3.10` -> `v0.3.10`).

- Only releases in the `Pending` phase can be approved. If the release is already approved, or is not in `Pending`, the command prints a notice and **exits 0** without changing anything - it does not treat these as errors.
- If the release is not found, it suggests the nearest versions and lists the pending releases available for that module.

### `d8 system module apply-now <module> <version>`

On Module v2, sets `packages.deckhouse.io/apply-now` to a pending target or planned version. The controller skips update windows through that version inclusive. Manual approval and compatibility checks still apply. The CLI preserves any higher limit already set.

On legacy clusters, forces immediate deployment of a `ModuleRelease` (for modules on the **Auto** policy that have update windows or a future `applyAfter`), by adding the annotation `modules.deckhouse.io/apply-now="true"`. Same argument rules, phase checks, exit-0-on-noop behavior, and not-found suggestions as `approve`.

### `d8 system module values <module>` / `snapshots <module>`

Both commands take one module name. They need permission to list pods and create `pods/exec` sessions in `d8-system`. The output can contain sensitive data.

- `values` prints the computed values, including defaults, settings and changes made by hooks. On Module v2, only `info.values` from the named package is printed. An active revision with no values returns `{}`. A missing module or a module without an active revision returns an error.
- `snapshots` prints the controller's current hook snapshots and operation counters by hook and Kubernetes binding. On Module v2, a module without initialized hooks can return `{}`. A binding with no matching objects has an empty `snapshot` list. The command keeps each engine's encoding. For example, a YAML field named `filterresult` on classic can appear as `filterResult` on Module v2.

On Module v2 these commands use the private package API and also accept `global`. For applications (`namespace.name`), use `d8 system api packages`.

| Flag | Short | Type | Default | Description |
|---|---|---|---|---|
| `--output` | `-o` | string | `yaml` | Output format: `yaml` or `json`. |

---

## Packages: `package`

### `d8 system package scan <repository-name>`

Triggers a full scan of a `PackageRepository` by creating a `PackageRepositoryOperation` resource (`deckhouse.io/v1alpha1`) with `spec.type: Update` and `spec.update.fullScan: true`. This is **fire-and-forget**: the command returns once the operation resource is created and does not wait for, or report, scan results. The repository name argument is required (shell completion offers existing `PackageRepository` names).

| Flag | Type | Default | Description |
|---|---|---|---|
| `--timeout` | duration | `5m` | Scan timeout embedded into the created resource (`spec.update.timeout`). This is the **scan-side** timeout, not the CLI's API timeout. |
| `--name` | string | auto-generated | Name for the `PackageRepositoryOperation`. If omitted, a name is generated (`<repo>-scan-manual-...`). An explicit name that already exists makes creation fail (no upsert). |
| `--dry-run` | bool | `false` | Print the resource that would be created (as YAML) without creating it. |

Note that `--dry-run` still contacts the cluster: the target `PackageRepository` is fetched (and validated to exist) *before* the dry-run branch, so dry-run needs connectivity and an existing repository.

---

## DKP licensing

`d8 system license` is an alias for `d8 system licenses` and supports the same flags and subcommands.

For BE, EE and CSE clusters that serve `EffectiveLicense`, you can register the cluster without opening a browser on the administration host.

1. Run `d8 system licenses request -o .` to create `deckhouse-cluster-<first 8 characters of cluster_id>-<YYYYMMDD>.jwt` in the current directory. Use `-o /path/to/data.jwt` to choose a file name. Existing files are preserved. Omit `-o` to print the JWT to stdout.
2. Transfer the file to a computer with access to the customer portal. Upload it and transfer the issued license key back to the administration host.
3. Run `d8 system licenses add -f license.jwt`. The fallback `d8 system licenses add <JWT>` can expose the key in shell history and process listings.
4. Run `d8 system licenses --keys` to check validation of each key and its records. The controller validates the key and removes keys that it supersedes. For manual removal, pass a name from this list to `d8 system licenses remove <name>`.

`d8 system licenses` shows compliance, expiry and the number of unlicensed nodes. For each metric, `LIMIT` is the granted quota, `USED` is the amount allocated against that quota and `CONSUMPTION` is the cluster's measured demand. Use `d8 system licenses nodes` to inspect each node's billing group, vCPU count and the reservation that makes a node free.

When `EffectiveLicense/deckhouse-platform` reports `status.compliance.state: Violation`, d8 prints a warning to stderr before command output. The check is best effort. A missing resource or denied access does not block other commands.

---

## Module convergence

`d8 system converge` shows what the Deckhouse leader is waiting for in Module v2. On classic clusters, use `d8 system queue main`.

```bash
d8 system converge
d8 system converge --watch
d8 system converge -o json | jq -e '.converged'
d8 system converge -o yaml
```

On a protected controller, `GET /api/v1/converge` requires the permission granted by the `access-to-deckhouse-debug` Role in `d8-system`. The `access-to-deckhouse-metrics` Role does not grant access to this endpoint. The CLI also needs to list pods and read the serving CA as described in [runtime API access](#runtime-api-api-hidden).

By default, the command prints one snapshot. Follow a waiting module (`○`) up the tree to find its blocker. If there are several blockers, the tree shows only the deepest one, breaking ties alphabetically. Running modules (`●`) show the current step when available. Failed modules (`×`) show the retry delay and the error below the module. `Paused` indicates a paused scheduler. `Blocked` means failures remain and no packages are running.

`--watch` (`-w`) refreshes text every second until Ctrl+C, including after `Converged`. During a leader change or a temporary connection failure, the watch shows the reason and the elapsed wait time. It resumes automatically when the next snapshot arrives. In a terminal, the tree fits the current window and reports how many lines are hidden. Omit `--watch` for the full tree. Redirected output contains complete snapshots separated by blank lines. Set `NO_COLOR=1` to disable colors.

`--output` (`-o`) accepts `text` (default), `json` or `yaml`. For scripts, use the boolean `converged` field from `GET /api/v1/converge`. A successful read exits with code 0 even when `converged` is false. JSON and YAML preserve the controller's fields, including the full `waitsFor` list, and require a single snapshot. Combining either format with `--watch` fails before contacting the cluster.

---

## Queues: `queue`

### `d8 system queue list`

The leader pod's `DECKHOUSE_ENABLE_MODULE_V2` flag determines which queues the command reads.

**Module v2** exposes hook queues at `GET /api/v1/queues/dump`. The command uses the same [runtime API access](#runtime-api-api-hidden) as `converge`, including the debug permission on protected controllers. A missing endpoint or denied request is reported directly.

```text
Hook queues   ● 1 running   × 1 retrying   1 idle   1 task waiting

prometheus
├─● main · 1 waiting
│   1. ● config.go · running 1s · Event (rules)
│   2. ○ labels.go · waiting 300ms · Event
│
└─× rules
    1. × rules.go · retry in 2s · 1 failure
         hook failed: exit status 1
```

Packages and queues are sorted by name. Numbers indicate execution order within one queue. A hook may appear more than once. One invocation may process several event contexts. Independent queues can run at the same time. For module dependencies, use [`d8 system converge`](#module-convergence).

The controller returns the full `waiting.count` and up to ten entries in `waiting.items` per queue. With 14 pending tasks and ten entries, the tree ends with `… 4 more waiting`. There is no next page. A running task is separate from the waiting list. A head waiting for a retry or the rate limiter is still in that list. The tree shows it once at position 1 and counts only the tasks behind it as waiting.

JSON and YAML preserve the controller's `lanes[package][queue]` response, including idle queues, statistics, the original counts and per-hook totals. The same limit applies to the ordered entries. To inspect one package, use `d8 system api queues dump --name NAME -o text`.

**Classic** returns the existing task queue dump, including the main queue. The default transport runs `curl` against the controller's Unix socket through `pods/exec`. On an unprotected classic controller, `--http` uses `pods/portforward` and reconnects on failure during a watch.

| Flag | Short | Type | Default | Description |
|---|---|---|---|---|
| `--output` | `-o` | string | `text` | Select `text`, `yaml` or `json`. |
| `--show-empty` | `-e` | bool | `false` | Include idle queues. On Module v2 this affects text only. |
| `--watch` | `-w` | bool | `false` | Refresh text every second until Ctrl+C. |
| `--http` | | bool | `false` | Use port forwarding on an unprotected classic cluster. |

On Module v2, `--watch` follows leader changes. During an election, `Waiting for a Deckhouse leader` shows how long the watch has been waiting. Refreshes resume automatically. When the tree exceeds the terminal height, a footer reports the number of hidden lines. Omit `--watch` or redirect output for complete frames. Set `NO_COLOR=1` to disable colors.

### `d8 system queue main`

**Classic** dumps the main task queue in `text` (default), `yaml` or `json` using `--output` (`-o`). Use `--http` for port forwarding on an unprotected controller.

**Module v2** has no shared main queue. The command only needs permission to list pods in `d8-system` to identify the leader and check the module engine. It prints a hint to stderr and exits with status 1. Stdout stays empty, including with `-o json`, `-o yaml` or `--http`. Use `d8 system converge` to check module convergence and `d8 system queue list` to inspect hook queues.

---

## Logs: `logs`

Streams the `deckhouse` container log from the leader pod (`d8-system`) through the Kubernetes log API and copies it to stdout verbatim (no JSON parsing or reformatting). There is no per-module filter - it streams the whole controller log.

| Flag | Short | Type | Default | Description |
|---|---|---|---|---|
| `--tail` | | int | `-1` | Limit output to the last N lines. `-1` means no limit (must be `>= -1`; `0` is also treated as no limit). |
| `--follow` | `-f` | bool | `false` | Stream new log lines as they arrive. |
| `--since` | | string | | Show logs newer than a relative duration, e.g. `5s`, `2m`, `1h`. |
| `--since-time` | | string | | Show logs after a timestamp, e.g. `2025-05-19 12:00:00` (interpreted as UTC). |

`--since` and `--since-time` are mutually exclusive. Logs come from the current leader pod's live container instance only (there is no `--previous` and no multi-replica aggregation).

---

## Debug archive: `collect-debug-info`

When stdout is a terminal, the built-in command saves a cluster snapshot as `deckhouse-debug-YYYY_MM_DD-HH-MM.tar.gz` in the working directory of the `d8` process. The name uses local time with minute precision. If the name is taken, the command tries suffixes `-2`, `-3`, and so on. When `d8` runs on a remote machine with a terminal, the archive is saved on that machine.

```bash
d8 system collect-debug-info

# Stream the archive to a file in the working directory.
d8 system collect-debug-info > deckhouse-debug-$(date +"%Y_%m_%d").tar.gz

# Stream the archive to an absolute path.
d8 system collect-debug-info > /home/admin/deckhouse-debug-$(date +"%Y_%m_%d").tar.gz
```

For non-terminal stdout, `d8` streams the binary archive directly. This includes redirection, pipes, and output captured by a CI runner. With `>`, the shell can create or truncate the target before `d8` starts. If collection fails or is interrupted, the target can be empty or incomplete. On Linux and macOS, cancellation interrupts writes to a blocked stdout pipe. If the reader closes the pipe, the command returns a write error and attempts to remove temporary files.

The client executes diagnostic commands inside the Deckhouse leader pod and packages their results where `d8` runs. The leader pod flag selects the controller snapshots. Kubernetes API discovery selects the module resources. If a Module v2 collector has a legacy equivalent, it discards partial results and retries that entry once on failure. A module is ready when `status.phase` is `Ready` on classic or `status.summary.state` is `Ready` on a Module v2 `deckhouse.io/v1beta1` resource. The CCM, CSI controller, and CAPO controller log collectors run once per matching ready cloud provider module. If the module list is unavailable, collectors with a stable file name still run and per-module templates are skipped. The archive report records the lookup error and the affected templates.

| Flag | Short | Type | Default | Description |
|---|---|---|---|---|
| `--exclude` | | string list | (none) | Comma-separated keys from `--list-exclude`, with optional file extensions and surrounding whitespace. Ordinary entries match by exact name. Use `ccm-logs`, `csi-controller-logs`, or `capo-controller-logs` to skip all provider-specific entries of that type. |
| `--list-exclude` | `-l` | bool | `false` | Print the combined set of keys for classic and Module v2 without contacting the cluster or creating an archive. |
| `--command-timeout` | | duration | `2m` | Positive timeout for leader lookup, module lookup, and each individual in-pod command. |
| `--request-interval` | | duration | `0` | Nonnegative pause after processing each result and before starting the next in-pod command. Use `0` to collect without a pause. |

Cloud provider log file names are generated from the active provider modules and vary between clusters. Use provider-independent `--exclude` keys such as `ccm-logs`, `csi-controller-logs`, and `capo-controller-logs` to run the same command across clusters. Each key excludes all matching provider entries. `--exclude` rejects generated file names.

On Module v2 the collector reads the controller's debug socket inside the leader pod. This uses the archive's existing `pods/exec` permission with either setting of `enableProtectedControllerAPI`. The following entries are specific to Module v2.

| Entry | Contents |
|---|---|
| `deckhouse-converge.json` | Convergence snapshot including all `waitsFor` dependencies. |
| `deckhouse-queues.json` | Hook queues by package, including the waiting counts and the tasks returned by the controller. |
| `deckhouse-scheduler.json` | Scheduler state for all packages. |
| `deckhouse-module-packages.json` | Package catalog with status. |
| `deckhouse-module-package-versions.json` | Package versions, usage and conditions. |
| `deckhouse-module-overrides.json` | External modules in development mode, their repository, requested image tag and installed version. |
| `deckhouse-package-repositories.json` | Repository addresses, scan status and package counts. Credentials and free-form scan messages are omitted. |

`deckhouse-queue.txt` contains the controller's hook queue table on Module v2. Use `--exclude deckhouse-queue` to skip both the text and JSON queue entries, or `--exclude deckhouse-queues` to skip only the JSON entry. `deckhouse-maintenance-modules.txt` uses `Module.spec.maintenance` on Module v2 and `ModuleConfig.spec.maintenance` on classic. The source, update policy and pull override entries are specific to classic. On Module v2, `deckhouse-enabled-modules.json` holds module status, installed versions and update plans. The module settings are collected separately in `deckhouse-module-configs.json`.

The archive includes `archive-diagnostics.txt` when a collector fails, times out, or emits diagnostic stderr even with a zero exit status, or when the module lookup fails. A successful `kubectl logs` request with an empty pod selection is marked `[INFO]` in the report. Output already collected is kept, so some entries can be empty or truncated. Recoverable diagnostics stay in the archive. Progress, the final path, and errors that stop collection go to stderr.

Resource entries that previously stored a sequence of JSON objects, such as `deckhouse-enabled-modules.json`, now store a single JSON array. Empty selections are represented by `[]`. Archive entry names and `--exclude` keys stay the same. Readers that parsed a sequence of objects should read an array instead. `d8-istio-custom-resources.json` contains an array of objects with `resource` (the CRD name) and `items` (the listed objects). `d8-all.json` and `d8-istio-custom-resources.json` keep successful results if an individual lookup fails, and `archive-diagnostics.txt` identifies the failed lookups.

`deckhouse-licensing.txt` contains the metadata of the `d8-system/cluster-key` Secret as JSON, a line containing `---`, and the JSON output for `effectivelicenses.deckhouse.io`. An absent Secret or a failed request produces `null` for that section. When the cluster does not serve the `EffectiveLicense` resource type and the Secret query succeeds, `archive-diagnostics.txt` reports it as `[INFO]`. Other request failures are recorded as errors. Both requests share the collector timeout. Use `--exclude deckhouse-licensing` to skip both requests. The Deckhouse pod's credentials need `list` access to `effectivelicenses.deckhouse.io` and `get` access to the named Secret.

When saving the archive itself, `d8` creates a unique `.deckhouse-debug-*.partial` file in the working directory before collecting. It writes the compressed archive to that file and publishes it under its final name after all writes succeed and the file is synced and closed. In stdout mode, `d8` streams the compressed archive directly.

On Linux, if the filesystem does not support renaming without replacing an existing file, `d8` tries to publish the archive via a hard link. If the link operation reports an error, `d8` checks whether the destination already refers to the completed archive. A rejected link reports the original filesystem error. If a name collision cannot be verified, `d8` stops trying new names and reports the verification error. When publication fails, the error includes the path of the completed `.partial` archive, which you can rename, move, or delete.

Output larger than 16 MiB per collector is buffered in a separate temporary file. That file is created in the working directory in file mode or in the system temporary directory in stdout mode, and is removed after its contents are added to the archive. If cleanup fails after a collector's output has been added to the archive, the command reports the temporary path in stderr and finishes the archive. File mode can require space for the compressed archive and the largest uncompressed collector result. A collection or write failure, or cancellation before publication, triggers temporary file cleanup. After forced termination, temporary files can remain.

**Handle the archive as sensitive.** It contains unredacted container logs and the full audit policy Secret (`kube-system-audit-policy.json`). The collector redacts `kubeRBACProxyCA` and the registry `dockercfg` in `cluster-global-values.json`. For the `cluster-key` Secret, it saves only metadata and strips the `kubectl.kubernetes.io/last-applied-configuration` annotation.

On Module v2, `cluster-global-values.json` contains only `info.values` from the global package dump. The collector masks known credential fields in global values, settings and registry data inside the pod. Module v2 configuration entries omit status and annotations, including copies of the applied settings. The classic module config and source entries retain status and omit the last-applied annotation. These filters do not cover arbitrary secrets in logs, error messages or custom fields. `--exclude deckhouse-licensing` only skips the licensing entry.

### `collect-debug-info virtualization`

Collects a separate, virtualization-focused archive containing the pod list of the `d8-virtualization` namespace and logs from every pod in it. Log collection uses kubectl's default container selection and requests all available lines. The default name is `deckhouse-debug-virtualization-YYYY_MM_DD-HH-MM.tar.gz`. Destination, collision handling, and stdout rules are the same as for the main archive.

```bash
d8 system collect-debug-info virtualization
d8 system collect-debug-info virtualization --skip-ds-logs

# Stream the archive to a file in the working directory.
d8 system collect-debug-info virtualization > deckhouse-debug-virtualization-$(date +"%Y_%m_%d").tar.gz

# Stream the archive to an absolute path.
d8 system collect-debug-info virtualization > /home/admin/deckhouse-debug-virtualization-$(date +"%Y_%m_%d").tar.gz
```

The client reads the pod list using your kubeconfig, so your account needs `list pods` in `d8-virtualization`. The command fails if the namespace cannot be listed or has no pods. The logs are collected inside the leader pod.

| Flag | Short | Type | Default | Description |
|---|---|---|---|---|
| `--skip-ds-logs` | | bool | `false` | Skip logs of pods owned by a DaemonSet (`virt-handler`, `virtualization-dra`, `vm-route-forge`, ...). |
| `--command-timeout` | | duration | `2m` | Positive timeout for leader lookup, virtualization pod lookup, and each individual in-pod command. |
| `--request-interval` | | duration | `0` | Nonnegative pause after processing each result and before starting the next in-pod command. |

---

## Runtime API: `api` (hidden)

`d8 system api` covers the runtime API of the Deckhouse controller, one leaf per route. The command is hidden from help because the API exists only when the controller runs Module v2 (`DECKHOUSE_ENABLE_MODULE_V2=true`, the global `moduleV2Enabled` setting). Without it the same port is served by addon-operator: `healthz`, `readyz` and `metrics` still answer, `/api/v1/...` and `/endpoints` answer 404.

The command selects the leader pod, or the replica named by `--pod`, through the Kubernetes API. For public routes, it chooses a transport from two environment variables of that pod's `deckhouse` container: `DECKHOUSE_ENABLE_PROTECTED_CONTROLLER_API`, which carries the `enableProtectedControllerAPI` setting of the `deckhouse` module, and `ADDON_OPERATOR_LISTEN_ADDRESS`:

| Pod configuration | Connection |
|---|---|
| Protection is `false` or the variable is absent; the listen address is `valueFrom.fieldRef.fieldPath: status.podIP` | Plain HTTP through Kubernetes `pods/proxy`, port `self` (normally 4222). No serving CA lookup is needed. |
| Protection is `true`; the listen address is `valueFrom.fieldRef.fieldPath: status.podIP` | Direct HTTPS to the Pod IP and the port `self` of the `deckhouse` container (4222 when the port is not declared). The controller serves it itself, and the request paths are the same as through `pods/proxy`. |
| The listen address is `value: "127.0.0.1"`, as in the initial bootstrap Pod | The command reports that the controller API is not reachable yet. |

The `https` port (4204) of the `kube-rbac-proxy` sidecar serves only the classic debug API. The command never uses it for the controller API.

For protected pods, the client reads the public serving CA from ConfigMap `d8-system/kube-rbac-proxy-ca.crt`, key `ca.crt`. It verifies the server name `deckhouse-kube-rbac-proxy.d8-system.svc` and presents the current kubeconfig identity using a bearer token, client certificate, or exec credentials. The workstation must have network access to the Pod/node IP. Kubernetes API access alone does not provide this connectivity: `pods/proxy` sends plain HTTP to the port and does not forward the caller's credentials.

Permissions are checked independently: `list pods` to find the leader or `get pods` for `--pod`; `get configmaps` for the named serving CA; and the route permission of the protected endpoint. In namespace `d8-system`, the metrics route checks `get` on `apps/deployments/prometheus-metrics` named `deckhouse`; API and pprof routes check `get` on `apps/deployments/http` named `debugSrv`. Exact probe routes are excluded from that authorization, but pod selection and CA discovery still require Kubernetes access. Unprotected pods require `get pods/proxy` instead of the CA and route permissions.

Unknown protection or listener configurations are rejected. TLS/authentication/authorization errors and redirects never trigger a fallback to another transport. Kubeconfig impersonation and custom transports are unsupported for the protected endpoint. A CLI that uses only `pods/proxy` cannot reach a protected controller API: it gets `HTTP 400: Client sent an HTTP request to an HTTPS server`.

This section describes the built-in command. An installed `system` plugin can replace that command tree; its command set and version are managed separately.

The `api packages` commands use the private Unix socket `/tmp/deckhouse-debug.socket` in the selected pod's `deckhouse` container. They require `create` on `pods/exec` in `d8-system` and permission to find the pod. They work with either value of `enableProtectedControllerAPI`. The private routes are absent from the TCP listener. The generic `api get` command always uses the public listener.

Raw YAML and JSON dumps, hook snapshots and rendered manifests can contain sensitive values and registry credentials. Treat them as confidential. Use `packages dump -o text` to inspect status without printing the package values or registry configuration.

| Flag | Type | Default | Description |
|---|---|---|---|
| `--pod` | string | the leader (`app=deckhouse,leader=true`) | Controller pod to query, e.g. a standby replica for `readyz`. |
| `--output`, `-o` | string | `yaml` | Dumps preserve the controller response for `yaml` and `json`. Use `text` for the hook queue tree, scheduler table or package details. |

| Command | Route | Answer |
|---|---|---|
| `healthz` | `GET /healthz` | `ok` |
| `readyz` | `GET /readyz` | 200 when ready (the leader finished its startup converge, a standby sees a ready leader), 500 with the reason otherwise; the command prints the message when ready and fails with `not ready: <reason>` otherwise |
| `endpoints` | `GET /endpoints` | `METHOD /route` lines |
| `metrics` | `GET /metrics` | Prometheus exposition |
| `pprof <name>` | `GET /debug/pprof/<name>` | Profile of `heap`, `goroutine`, `allocs`, `block`, `mutex`, `threadcreate`, `profile`/`trace` (`--seconds`), `cmdline`, `symbol`; binary output is refused on a terminal unless `--debug 1` or `2` asks for text |
| `get <path>` | public listener, query included | The body as is |
| `queues dump [--name P]` | `GET /api/v1/queues/dump` | Hook queues by package in `lanes`. `--name` requests one package and includes its idle queues in text output. |
| `scheduler dump [--name P]` | `GET /api/v1/scheduler/dump` | Scheduling decisions by package. `--name` selects one package, including dependencies and subscriptions. The controller returns `null` for an unknown name. |
| `requirements dump` | `GET /api/v1/requirements/dump` | `RequirementsDump`: requirement key to value |
| `packages dump [--name P]` | `GET /api/v1/packages/dump` | Applications keyed by `<namespace>.<name>` and modules keyed by name. Each entry contains `report`, `observed`, `info` and optional `lanes`. A named lookup returns one entry or `null`. |
| `packages global dump` | `GET /api/v1/packages/global/dump` | The global package with its values in `info.values`, or `null` until the runtime initializes it |
| `packages render <name>` | `GET /api/v1/packages/render/<name>` | Rendered Helm manifests (YAML); 400 for a package without a chart, 500 when rendering fails, an unknown package included (`render failed: no package found`) |
| `packages snapshots <name>` | `GET /api/v1/packages/snapshots/<name>` | `Snapshots`: hook to Kubernetes binding to objects and informer counters; 404 for an unknown package |

### Inspect scheduling decisions

```bash
d8 system api scheduler dump -o text
d8 system api scheduler dump --name monitoring-kubernetes -o text
```

The table shows whether the scheduler is paused and lists packages by effective order, then by name. `ORDER` is the declared order. `EFFECTIVE` includes adjustments for dependencies. Below 120 columns, `EFF` stands for `EFFECTIVE`. Below 100 columns, the table omits `ORDER` and shortens `CONVERGED` to `CONV`.

`DECISION` and `REASON` explain whether the scheduler enables a package. An open `GATE` permits a run. It does not indicate that a run has started. Disabled packages can also be converged. Before the first decision, the table shows `-` for the decision, gate and convergence.

With `--name`, text output includes the decision message when present, both orders, dependency version constraints, required or optional status and subscriptions. These are declared dependencies. Use `d8 system converge` to see what packages are waiting for right now. The named response has no global pause flag.

### Inspect package state

```bash
d8 system api packages dump -o text
d8 system api packages dump --name monitoring-kubernetes -o text
d8 system api packages dump --name team-a.my-app -o json
```

Text output lists applications first and modules second. Each group is sorted by name. For `global`, use `d8 system api packages global dump`.

| Column | Meaning |
|---|---|
| `VERSION` | Activated revision from `report.currentVersion`. The candidate may still be waiting for an update window or a successful retry. |
| `ENABLED` | The controller's decision to enable the package. |
| `RUNNING` | Runtime state from `info.running`. A dash indicates missing data, including a package with no active revision. |
| `WORKLOADS` | Workload health from `observed.health.state`. `None` means the package has no workloads. A dash means health is unknown. |
| `NOTES` | Maintenance, configuration or hook errors, readiness probe failures, update status and total waiting tasks. |

Below 100 columns the headings shorten to `ON` and `RUN`. A package can be running with ready workloads while an event hook is failing. With `--name`, the text view shows the lifecycle conditions, the revision of the last operation when it differs, the update candidate, active queues and reported errors. An unknown name returns an error in text mode. JSON and YAML preserve the controller's `null` response.

### Controller responses

The response types live in `internal/system/cmd/api/apiclient/types.go` and the snapshot packages `internal/converge`, `internal/hookqueue`, `internal/packages` and `internal/scheduler`. The client reports failures with sentinel errors for `errors.Is` (`apiclient/errors.go`): a non-2xx answer is a `StatusError` that unwraps to `ErrNotFound` (404), `ErrBadRequest` (400) or `ErrServerError` (5xx); a dump that answers `null` for `--name` is `ErrUnknownPackage`, the global module before initialization `ErrGlobalNotLoaded`; `ErrNotReady`, `ErrNoLeader` and `ErrNoSelfPort` cover readiness and the pod lookup. Fixtures in `apiclient/testdata` check typed response fields. The package text view decodes a diagnostic subset. The JSON and YAML commands preserve additional fields.

---

## Examples

```bash
# --- Configuration ---

# View the cluster configuration
d8 system get cluster-configuration

# Extract one field with yq
d8 system get provider-cluster-configuration | yq '.masterNodeGroup.replicas'

# Edit the static cluster configuration in a specific editor
d8 system edit static-cluster-configuration --editor nano


# --- Modules ---

# List enabled modules as JSON
d8 system module list -o json

# Enable / disable a module
d8 system module enable  cert-manager
d8 system module disable cni-cilium

# Put a module into maintenance mode to hand-edit its resources, then release it
d8 system module maintenance enable  my-module
d8 system module maintenance disable my-module

# Approve the next version in the update plan
d8 system module approve csi-hpe v0.3.10

# Skip update windows through this version. Manual updates still need approval.
d8 system module apply-now csi-hpe 0.3.10

# Inspect a module's computed values and hook snapshots
d8 system module values    prometheus -o json
d8 system module snapshots node-manager


# --- Packages ---

# Trigger a repository scan; preview first with --dry-run
d8 system package scan my-repo --dry-run
d8 system package scan my-repo --timeout 10m


# --- Queues ---

# Dump all queues, including empty ones, as YAML
d8 system queue list -o yaml --show-empty

# Live-watch the queues (text only, Ctrl+C to stop)
d8 system queue list --watch

# Unprotected classic clusters only (needs pods/portforward)
d8 system queue list --watch --http

# Just the classic main queue
d8 system queue main


# --- Logs ---

# Follow the controller log, last 100 lines to start
d8 system logs --tail 100 --follow

# Everything from the last 15 minutes
d8 system logs --since 15m


# --- Debug archive ---

# List what can be excluded, then collect a trimmed archive
d8 system collect-debug-info --list-exclude
d8 system collect-debug-info --exclude ccm-logs,csi-controller-logs

# Collect the virtualization-only archive, without DaemonSet pod logs
d8 system collect-debug-info virtualization --skip-ds-logs


# --- Global flags ---

# Target a specific cluster/context
d8 system --kubeconfig ~/.kube/prod.config --context prod module list
```

---

## Behavior and safety notes

- **`edit` writes live, unvalidated.** No schema check, no diff, no confirmation - the patch lands on the `kube-system` Secret the moment you save a changed file. Quit the editor with a non-zero status to cancel.
- **On legacy clusters, `disable` creates a `ModuleConfig`** when none exists (as a disabled config), whereas **`maintenance` requires** the `ModuleConfig` to pre-exist. `enable`/`disable` auto-create; `maintenance` does not.
- **Module updates.** On Module v2, `approve` sets `Module.spec.packageVersion` to the next version in `status.update.plan`. `apply-now` sets the `packages.deckhouse.io/apply-now` annotation on the Module. On classic clusters, both commands annotate a pending `ModuleRelease`. Repeating an already applied request skips the write.
- **`package scan` does not scan locally and does not wait.** It creates a `PackageRepositoryOperation` and returns; results are reported by the platform, not the CLI.
- **Leader discovery.** `module list` needs the leader only on classic clusters or during legacy fallback. `module values`, `module snapshots`, `queue` commands and `collect-debug-info` look for a pod matching `app=deckhouse,leader=true` in `d8-system` on both engines. If the leader is unavailable, retry after the election. On Module v2, `queue list --watch` retries automatically.
- **The debug archive is sensitive** (unredacted logs and the raw audit policy Secret, `kube-system-audit-policy.json`) and should be stored and shared securely.
- **`collect-debug-info` takes no positional arguments.** A misspelled subcommand (`virtualisation`) is rejected with `unknown command` instead of silently running the full cluster-wide collection.
- **stdout vs stderr:** `module` state changes print to stdout while notices/warnings/errors print to stderr, which makes it easy to script against applied changes only.
