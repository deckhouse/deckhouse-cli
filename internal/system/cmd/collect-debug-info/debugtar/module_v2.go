package debugtar

import "github.com/deckhouse/deckhouse-cli/internal/system/cmd/api/apiclient"

const (
	getModuleConfigs  = "kubectl get moduleconfig -o json"
	getClassicModules = "kubectl get modules.v1alpha1.deckhouse.io -o json"
	getModulesV2      = "kubectl get modules.v1beta1.deckhouse.io -o json"
	readyModuleFields = listItems + ` | {items: map({
  metadata: {name: .metadata.name},
  status: {summary: {state: .status.summary.state}}
})}`

	// The archive already runs in the leader pod. Its socket serves both
	// public snapshots and the private global dump, even with API protection.
	controllerAPI = "curl --disable --silent --show-error --fail --noproxy '*' --globoff --unix-socket " +
		apiclient.DebugSocket + " http://localhost" + apiclient.APIPrefix
)

var controllerV2Commands = []command{
	{
		File: "deckhouse-queue.txt",
		Cmd:  "deckhouse-controller",
		Args: []string{"packages", "queue", "dump"},
	},
	jsonCommand("deckhouse-converge.json", controllerAPI+"/converge", `select((.converged | type) == "boolean")`),
	jsonCommand("deckhouse-queues.json", controllerAPI+"/queues/dump", `select((.lanes | type) == "object")`),
	jsonCommand("deckhouse-scheduler.json", controllerAPI+"/scheduler/dump", `select((.nodes | type) == "object")`),
	jsonCommand("cluster-global-values.json", controllerAPI+"/packages/global/dump",
		`.info.values | select(type == "object") | `+redactValues),
}

var resourceV2Commands = []command{
	resourceCommand("deckhouse-enabled-modules.json",
		getModulesV2, listItems+` | map({name:.metadata.name, enabled:.status.enabled,
			currentVersion:.status.currentVersion, summary:.status.summary, update:.status.update}) | `+redactValues,
		getClassicModules, listItems+` | map(del(.spec, .metadata.annotations, .status.lastAppliedConfiguration))`),
	resourceCommand("deckhouse-module-configs.json",
		getModulesV2, moduleConfigs, getModuleConfigs, moduleConfigs),
	resourceCommand("deckhouse-package-repositories.json",
		"kubectl get packagerepositories.v1alpha1.deckhouse.io -o json", listItems+` | `+repositorySummary,
		"kubectl get modulesources.deckhouse.io -o json", listItems+` | `+repositorySummary),
	resourceCommand("deckhouse-module-packages.json",
		"kubectl get modulepackages.deckhouse.io -o json", listItems+` | map({name:.metadata.name, status}) | `+redactValues,
		getClassicModules, listItems+` | map({name:.metadata.name, properties}) | `+redactValues),
	resourceCommand("deckhouse-module-package-versions.json",
		"kubectl get modulepackageversions.deckhouse.io -o json", listItems+` | map({name:.metadata.name, spec,
			used:.status.used, conditions:.status.conditions}) | `+redactValues,
		"kubectl get modulereleases.deckhouse.io -o json", listItems+` | map({name:.metadata.name, spec, status}) | `+redactValues),
	jsonCommand("deckhouse-module-overrides.json", getModulesV2, listItems+` | `+moduleOverrides),
	maintenanceCommand(getModulesV2).withFallback(maintenanceCommand(getModuleConfigs)),
}

func maintenanceCommand(query string) command {
	return command{
		File: "deckhouse-maintenance-modules.txt",
		Cmd:  "bash",
		Args: []string{"-c", `set -o pipefail; ` + query + ` | jq -r '.items[] | select(.spec.maintenance == "NoResourceReconciliation") | .metadata.name' 2>/dev/null`},
	}
}

func (c command) withFallback(legacy command) command {
	c.Fallback = &legacy
	return c
}

func resourceCommand(file, query, filter, legacyQuery, legacyFilter string) command {
	return jsonCommand(file, query, filter).withFallback(jsonCommand(file, legacyQuery, legacyFilter))
}

// Filter in the pod. Only the selected JSON may reach archive buffers or temporary files.
// jq errors may quote values from a malformed response.
func filteredJSON(query, filter string) string {
	return `set -o pipefail
` + query + ` | jq -se 'select(length == 1) | .[0] | select(type == "object") | ` + filter + `' 2>/dev/null ||
  { echo "Could not read or filter JSON" >&2; exit 1; }`
}

func jsonCommand(file, query, filter string) command {
	return command{File: file, Cmd: "bash", Args: []string{"-c", filteredJSON(query, filter)}}
}

const listItems = `.items | select(type == "array")`

// The registry module can store credentials in settings and in applied
// configuration. The global module also includes a CA with its private key.
const redactValues = `walk(
  if type == "object" then
    with_entries(
      if (.key | test("(password|token|secret|license|licenseKey|docker(cfg|configjson)|apiKey|accessKey|privateKey|credentials?|kubeRBACProxyCA)$"; "i"))
      then .value = "REDACTED" else . end)
  else . end)`

// ModuleConfig can mirror Module settings. Annotations may contain a
// serialized copy of the object, and status may repeat the applied settings.
const moduleConfigs = `select((.items | type) == "array") | .items |= map(del(.metadata.annotations, .status) | ` + redactModule + `)`
const classicModuleConfigs = `select((.items | type) == "array") | .items |= map(` + redactModule + `)`

const redactModule = `del(.metadata.annotations["kubectl.kubernetes.io/last-applied-configuration"])
  | (.spec.settings, .spec.registry, .status.lastAppliedConfiguration | select(. != null)) |=
      if type == "object" then ` + redactValues + ` else "REDACTED" end`

// Only the repository address and scan status are needed for diagnostics.
// Omit registry credentials, annotations and free-form server messages.
const repositorySummary = `map({
  name: .metadata.name,
  repo: (.spec.registry.repo | if type == "string" and (test("[@?#]") | not) then . else "REDACTED" end),
  phase: .status.phase,
  lastScanTime: .status.lastScanTime,
  lastChangeTime: .status.lastChangeTime,
  packagesCount: .status.packagesCount,
  conditions: [.status.conditions[]? | {type, status, reason, lastTransitionTime}]
})`

// Older v2 controllers stored the tag directly in an annotation.
// An explicit dev-mode setting takes precedence over that annotation.
const moduleOverrides = `[
  .[] | select(.metadata.name != "global" and .spec.packageRepositoryName != "embedded")
  | .metadata.annotations as $annotations
  | $annotations["packages.deckhouse.io/dev-mode"] as $mode
  | (if $mode == "true" then .spec.packageVersion
     elif $mode == null then $annotations["packages.deckhouse.io/dev-tag"]
     else null end) as $tag
  | select(($tag | type) == "string" and $tag != "")
  | {name: .metadata.name, packageRepositoryName: .spec.packageRepositoryName, tag: $tag,
     currentVersion: .status.currentVersion.version}
]`
