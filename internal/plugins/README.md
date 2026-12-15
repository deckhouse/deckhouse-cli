# d8 plugins

The `internal/plugins` package manages d8 plugins: standalone binaries
published to an OCI registry that d8 installs, updates, and runs as if
they were native subcommands. The machinery lives in this package (the
`Manager`); the `d8 dist plugins` cobra commands are a thin layer on top of it
in `internal/plugins/cmd` (package `pluginscmd`), one file per command,
mounted as a subtree of `d8 dist` (`internal/dist/cmd`) - the same
machinery/commands split `internal/selfupdate` / `internal/dist/cmd` uses.

## Why

- Isolate dependencies and let teams develop plugins independently of d8.
- Keep `d8` itself compact - heavy functionality ships as plugins.
- Check requirements for Kubernetes, Deckhouse, modules and other plugins during installation and normal execution.

## Commands

| Command | What it does |
|---|---|
| `d8 dist plugins install <name> [--version X] [--use-major N] [--force]` | install a plugin, switch its version, or update it - installing one that is already present updates it to the newest cluster-compatible version within its current major |
| `d8 dist plugins install --all [--force]` | the same for every installed plugin at once, each within its own major. Rejects `--version` and `--use-major`, which pin a single plugin |
| `d8 dist plugins list` | the plugins installed on disk, plus - only on a transport that can enumerate, i.e. `--source` - those published in the registry and ready to install |
| `d8 dist plugins versions <name>` | List published versions of a plugin by name and mark the installed version. For older releases with platform-specific tags, the output groups platforms by version. |
| `d8 dist plugins contract <name>` | show a plugin's contract |
| `d8 dist plugins remove <name>` | remove an installed plugin |
| `d8 <name> ...` | Run a plugin by name. For an unknown command, d8 installs the plugin on first use. |

## Overriding a built-in command

A handful of top-level commands are **overridable**: `delivery-kit`, `data`, `snapshot`, `iam`, `network`, `v`, `stronghold`, `package` and `system`. Install a plugin named exactly like one of them and it takes the command over; with no such plugin installed, the built-in implementation serves it. The table lives in `overridableCommands` (`cmd/d8/root.go`).

Details worth knowing:

- **First use.** Install a plugin explicitly, for example with `d8 dist plugins install system`. Until installation, `d8 system` runs the built-in command. For a valid plugin name that matches no command or alias, `d8 <name>` runs the local copy or automatically installs and runs the plugin through the proxy, even with `--help`. A typo that matches a published plugin will execute it.
- **Canonical names only.** A plugin must match the command's own name, never one of its aliases - there is no `dk` plugin, only `delivery-kit`. The built-in's aliases carry over to the wrapper, so `d8 dk` and `d8 s` keep working after an override.
- **Lookup.** At startup d8 searches the root configured by `DECKHOUSE_CLI_PATH` (default `/opt/deckhouse/lib/deckhouse-cli`) and `~/.deckhouse-cli` for each plugin. If a name appears in both, the configured root wins. The `--plugins-dir` flag applies to management commands only.
- **Dependency bookkeeping.** `delivery-kit` and `package` satisfy a plugin's dependency on that name while they ship as built-ins. Once a plugin takes one over, the name drops off that list and the dependency resolves against the real plugin, version constraints included.

## Transports

Plugins reach the registry over one of two transports, chosen in
`InitPluginServices` (`init.go`) by whether the hidden `--source` flag is set. Both
implement `pluginSource` (`source.go`) and report which one they are via
`Transport()`, so a message can name the transport instead of leaving it implicit.

They differ in one capability, expressed as the separate `pluginCatalog` interface:

| | `TransportRPP` | `TransportRegistry` |
|---|---|---|
| selected by | default | `--source` |
| credentials | none (kubeconfig identity) | registry login / license |
| install, update, versions, contract (by exact name) | yes | yes |
| **enumerate published plugins** (`pluginCatalog`) | **no** | yes |
| cluster-side requirement checks | enforced | force-skipped |

Enumeration is a property of the transport, not a runtime failure. The catalog is
the tag list of the `deckhouse-cli/plugins` repository, and the proxy allowlist
(`isAllowedCLIImagePath` in the Deckhouse repo) admits only `deckhouse-cli` and
`deckhouse-cli/plugins/<name>`, explicitly refusing the bare `deckhouse-cli/plugins`
path. So `rppPluginSource` does not implement `pluginCatalog` and never issues the
request; `AvailablePlugins` returns `ErrCatalogUnsupported` naming the transport, and
`d8 dist plugins list` prints its installed half as usual.

- **`rppPluginSource` (default).** Installation uses the kubeconfig identity and the `d8:registry-packages-proxy:cli-download` role to fetch plugins by name. When running an installed plugin, d8 reads its cached contract. Cluster checks require access to the Kubernetes API when the contract declares cluster requirements. See [RPP access requirements](../../docs/self-update.md#3-requirements).
- **`registryPluginSource` (`source_legacy.go`) - `TransportRegistry`, a temporary,
  hidden `--source` bypass.** It pulls straight from a registry repo with go-containerregistry,
  skipping the proxy and the cluster, and force-sets `--skip-cluster-checks`. It
  exists for pre-#386 workflows and is documented for removal (grep marker
  `legacy --source`).

## What a plugin image contains

- `plugin` - the executable, in the image layers;
- the contract - name, version, description, requested env vars, flags, and
  `requirements` (Kubernetes / Deckhouse / modules / plugins) - published as a
  base64-JSON `contract` annotation on the image manifest.

The RPP source fetches the raw image manifest over the proxy `manifests/<ref>`
route (a single manifest fetch, no layer pull) and reads the contract from its
base64-JSON `contract` annotation itself. The binary is pulled separately (full
image, over the `images/<version>` route) only when a plugin is installed.

## On-disk layout

```
<plugins-dir>/                       # /opt/deckhouse/lib/deckhouse-cli by default
├── plugins/<name>/
│   ├── v<major>/<name>             # one binary per major version
│   ├── current -> v<major>/<name>  # the active version (atomic symlink swap)
│   └── install.lock                # one install lock per plugin
└── cache/contracts/<name>.json     # contract of the installed version (atomic writes)
```

- `d8 dist plugins` falls back to `~/.deckhouse-cli` if the configured plugins directory cannot be created or written due to permissions. The same check applies when the directory already exists.
- Command registration looks for a `current` entry. The local listing can include a directory left over from an incomplete install.

## How install works (`InstallPlugin`)

1. Validate the plugin name (a single OCI path component - nothing else may
   reach filesystem paths or registry routes).
2. Pick the version (see policy below) and take the per-plugin lock.
3. If the selected version is already current - nothing to do (`--force` re-pulls).
4. Fetch the contract and validate ALL requirements BEFORE any switch -
   including the fast path that merely repoints `current` to an already
   installed version.
5. Download into a staged file (`<binary>.new`) - the live binary keeps working
   for the whole download.
6. Smoke-test the staged binary (`--version`, fallback `version`; only a clean
   exit is required) - a corrupt or wrong-platform artifact is rejected before
   it replaces anything.
7. Atomically swap the new binary in (rename over the live one - the original is
   untouched on failure), write the contract cache, then atomically repoint `current`.

A failure at any step leaves the previous version installed and working.

## Version selection policy

- Default pick: the **newest stable** semver tag whose **cluster-side
  requirements are satisfied** AND whose **plugin->plugin dependency chain is
  resolvable** - versions are probed newest to oldest and the first that passes
  both wins (a too-new release, or one whose dependencies cannot be satisfied,
  does not block updates).
- Repeat `install <name>` to update within the major selected by `current`. Use `--use-major N` to choose another major or `--version <tag>` for an exact release. A dangling `current` link can lose the major pin (see [known limitations](../../docs/plugins.md#15-known-deviations)).
- **Downgrade guard**: the implicit path never installs a version older than the
  installed one - e.g. when the newest tag's contract is temporarily unreadable.
  Downgrades are explicit only (`--version`, `--use-major`).
- Pre-releases (`rc`/`alpha`/`beta`) are never picked by default; install them
  via `--version`.
- An unreachable cluster or a malformed contract is a hard error, not a silent
  fallback to an older version.

## Requirements enforcement

- **Cluster-side** (`kubernetes`, `deckhouse`, and `modules` -
  mandatory/conditional/anyOf/**noneOf**, the last *forbidding* a module):
  verified against a one-shot cluster snapshot (the `requirements/` package)
  built from three reads - the API-server version, the `deckhouse` deployment's
  `core.deckhouse.io/version` annotation, and a `modules.deckhouse.io` list. The
  snapshot is lazy (built only when the plugin declares such requirements), cached once per run, and bounded by a
  30s probe timeout. A non-release Deckhouse version (e.g. `dev`) skips the
  Deckhouse check with a warning rather than failing.
- **Plugin-to-plugin**: a plugin's mandatory dependencies are installed and
  upgraded automatically (the resolution planner: constraint-aware, newest
  satisfying version, within each dependency's own major - or across it when
  `--use-major` cascades). Conflicts with already-installed plugins skip a
  candidate during selection. Conditional dependencies are enforced only when
  that plugin is already installed and are never auto-installed.
- **At runtime.** The wrapper checks the cached contract on normal invocations. Help, version flags and completion requests can run offline. See [pre-run checks](../../docs/plugins.md#122-pre-run-gate) for the argument rules.
- Escape hatch for air-gapped setups: `--skip-cluster-checks` /
  `D8_PLUGINS_SKIP_CLUSTER_CHECKS=1` (downgrades the check to a warning).

## Running a plugin (the wrapper)

- All arguments are forwarded verbatim (the wrapper parses no flags itself).
- Env requested by the contract is injected: `KUBECONFIG` (the path d8 uses)
  and `PLUGINS_CALLER` (the d8 executable); everything else passes through.
- stdin/stdout/stderr are inherited; the plugin's exact exit code is propagated.
- On d8's own termination the plugin gets SIGTERM and a grace period, not an
  instant SIGKILL.

## Switches

| Need | How |
|---|---|
| install root | `--plugins-dir` / `DECKHOUSE_CLI_PATH` |
| identity (rpp + cluster checks) | `-k/--kubeconfig`, `--context` |
| RPP endpoint / TLS | `--rpp-endpoint`, `--rpp-ca-file` |
| skip TLS verification on both legs (API server and proxy) | `--insecure-skip-tls-verify` |
| skip cluster-side requirement checks | `--skip-cluster-checks` / `D8_PLUGINS_SKIP_CLUSTER_CHECKS=1` |

## Air-gapped delivery

When mirroring platform images, `d8 mirror pull` includes the `system` and `package` plugins when available. It also selects plugins required by mirrored modules and resolves mandatory plugin dependencies. Use `--include-plugin` to request additional plugins. See [Plugin Mirroring](../mirror/README.MD#plugin-mirroring) for the selection rules, proxy registry restrictions and target paths.

## Boundaries and deliberate decisions

- Enumerating the published plugins works only over `TransportRegistry`; the proxy
  allowlist refuses the plugins-repository path, so `list` reports that half as
  unsupported and still prints the installed half. See **Transports** above.
- `d8 dist plugins install` compares the version reported by the executable with the selected tag. A plugin should print its SemVer version when invoked with `--version`.
- Dependency resolution is dry-run during selection (a candidate whose chain
  cannot be resolved is skipped); the chain is actually installed only for the
  finally chosen version. Recursion has a cycle guard and a depth cap.
- Dependencies are only upgraded, never downgraded, to satisfy a constraint.
- A plugin contract may depend on **external** modules only (those served from
  `deckhouse/<edition>/modules/<name>`), never on modules embedded in the
  platform image: `d8 mirror` auto-selects plugins from the mirrored external
  modules alone, so an embedded-module requirement never triggers selection
  and, as a secondary requirement, gets the plugin skipped as "not in the
  bundle".

## Package map

| File | Responsibility |
|---|---|
| `plugins.go` | the `Manager`: shared state of the plugin machinery |
| `install.go` | the install pipeline: lock, staged download, smoke, atomic swap, idempotency |
| `select.go` | newest-compatible version selection, contract memoization |
| `planner.go` | plugin-to-plugin dependency resolution: constraint-aware planning, conflict/cycle/depth guards, upgrade-only |
| `update.go` | `UpdateAll` (behind `install --all`), installed-plugin discovery, home-fallback switch |
| `remove.go` | `Remove` / `RemoveAll` |
| `validators.go` | plugin-to-plugin requirement checks + the Manager glue over `requirements/` (snapshot cache, kubeconfig clients, `--skip-cluster-checks`) |
| `requirements/` | cluster-side requirements: the one-shot cluster snapshot (k8s / Deckhouse / modules) and the named checks against it |
| `run.go` | running an installed plugin: requirement gate, env injection, exec |
| `list.go` / `versions.go` | data for the `list` / `versions` commands |
| `source.go` / `rpp_source.go` / `init.go` | the `pluginSource` interface, its default RPP implementation, and source selection |
| `source_legacy.go` | the hidden `--source` direct-registry bypass (temporary, pre-#386; force-enables `--skip-cluster-checks`) |
| `builtins.go` | built-in command names (`delivery-kit`, `package`) that satisfy a same-named plugin dependency by presence - no version check, no registry lookup |
| `layout/` | on-disk path layout |
| `flags/` | the plugin-specific flag set (`--plugins-dir`, `--skip-cluster-checks`); the kubeconfig and `rpp-*` flags live on the `d8 dist` root and are inherited |
| `cmd/` | the `d8 dist plugins ...` command tree and the per-plugin wrapper command, one file per command |
| `cmd/errdetect/` | maps registry-packages-proxy errors (401/403/404/5xx/endpoint-discovery) to actionable hints |

Related: `internal/rpp` (proxy HTTP client), `internal/lockfile` (install lock),
`internal/selfupdate` (the same store-and-symlink update pattern for the d8
binary itself).
