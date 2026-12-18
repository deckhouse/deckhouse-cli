package debugtar

// This file holds the command table of the cluster-wide debug archive and
// nothing else: which command produces which archive entry. The table of the
// separate virtualization archive lives in virtualization.go, the shape of a
// single entry in commandtype.go, and the mechanics of selecting, excluding and
// running these commands in selection.go, exclude.go and archive.go.

const licensingArchiveFile = "deckhouse-licensing.txt"

const listItemsFilter = `if length == 0 then []
elif length == 1 and (.[0].items | type) == "array" then .[0].items
else error("expected one Kubernetes List with an items array") end`

const listItemsCommand = `jq -se '` + listItemsFilter + `'`

const collectNamespaceResources = `set -o pipefail
status=0
if ! namespaces=$(kubectl get ns -o go-template='{{range .items}}{{.metadata.name}}{{"\n"}}{{end}}' -l heritage=deckhouse); then
  echo 'Could not discover Deckhouse namespaces' >&2
  namespaces=
  status=1
fi

printf '[' || exit 1
separator=
while IFS= read -r ns; do
  if [[ -z "$ns" ]]; then continue; fi
  if ! items=$(kubectl -n "$ns" get all -o json |
    jq -ser '(` + listItemsFilter + `) | @json | .[1:-1]'); then
    printf 'Could not collect resources in namespace %s\n' "$ns" >&2
    status=1
    continue
  fi
  if [[ -n "$items" ]]; then
    printf '%s%s' "$separator" "$items" || exit 1
    separator=,
  fi
done <<< "$namespaces"$'\n'kube-system
printf ']\n' || exit 1
exit "$status"`

const collectIstioCustomResources = `set -o pipefail
if ! crds=$(kubectl get crds -o go-template='{{range .items}}{{.metadata.name}}{{"\n"}}{{end}}'); then
  echo 'Could not discover Istio and Gateway API CRDs' >&2
  printf '[]\n'
  exit 1
fi

status=0
printf '[' || exit 1
separator=
while IFS= read -r crd; do
  case "$crd" in
    *.istio.io|*.gateway.networking.k8s.io) ;;
    *) continue ;;
  esac
  if ! resources=$(kubectl get "$crd" -A -o json |
    jq -sec --arg resource "$crd" '(` + listItemsFilter + `) | {resource: $resource, items: .}'); then
    printf 'Could not collect resources for CRD %s\n' "$crd" >&2
    status=1
    continue
  fi
  printf '%s%s' "$separator" "$resources" || exit 1
  separator=,
done <<< "$crds"
printf ']\n' || exit 1
exit "$status"`

// debugCommands - a complete list of commands for collecting debug information.
var debugCommands = []command{
	{
		File: "deckhouse-queue.txt",
		Cmd:  "deckhouse-controller",
		Args: []string{"queue", "list"},
	},
	{
		File: "cluster-global-values.json",
		Cmd:  "bash",
		Args: []string{"-c", `set -o pipefail; deckhouse-controller global values -o json | jq '.internal.modules.kubeRBACProxyCA = "REDACTED" | .modulesImages.registry.dockercfg = "REDACTED"'`},
	},
	{
		File: "deckhouse-enabled-modules.json",
		Cmd:  "bash",
		Args: []string{"-c", "set -o pipefail; kubectl get modules -o json | " + listItemsCommand},
	},
	{
		File: "deckhouse-module-sources.json",
		Cmd:  "bash",
		Args: []string{"-c", "set -o pipefail; kubectl get modulesources -o json | " + listItemsCommand},
	},
	{
		File: "deckhouse-module-pull-overrides.json",
		Cmd:  "bash",
		Args: []string{"-c", "set -o pipefail; kubectl get modulepulloverrides -o json | " + listItemsCommand},
	},
	{
		File: "deckhouse-module-update-policies.json",
		Cmd:  "bash",
		Args: []string{"-c", "set -o pipefail; kubectl get moduleupdatepolicies -o json | " + listItemsCommand},
	},
	{
		File: "deckhouse-maintenance-modules.txt",
		Cmd:  "bash",
		Args: []string{"-c", `set -o pipefail; kubectl get moduleconfig -ojson | jq -r '.items[] | select(.spec.maintenance == "NoResourceReconciliation") | .metadata.name'`},
	},
	{
		File: "cluster-events.json",
		Cmd:  "kubectl",
		Args: []string{"get", "events", "--sort-by=.metadata.creationTimestamp", "-A", "-o", "json"},
	},
	{
		File: "d8-all.json",
		Cmd:  "bash",
		Args: []string{"-c", collectNamespaceResources},
	},
	{
		File: "cluster-node-groups.json",
		Cmd:  "kubectl",
		Args: []string{"get", "nodegroups", "-A", "-o", "json"},
	},
	{
		File: "cluster-node-group-configuration.json",
		Cmd:  "kubectl",
		Args: []string{"get", "nodegroupconfiguration", "-A", "-o", "json"},
	},
	{
		File: "cluster-nodes.json",
		Cmd:  "kubectl",
		Args: []string{"get", "nodes", "-A", "-o", "json"},
	},
	{
		File: "cluster-namespace.json",
		Cmd:  "kubectl",
		Args: []string{"get", "namespaces", "-o", "json"},
	},
	{
		File: "instance-manager-capi-machines.json",
		Cmd:  "bash",
		Args: []string{"-c", "set -o pipefail; kubectl -n d8-cloud-instance-manager get machines.cluster.x-k8s.io -o json | " + listItemsCommand},
	},
	{
		File: "instance-manager-instances.json",
		Cmd:  "bash",
		Args: []string{"-c", "set -o pipefail; kubectl get instances.deckhouse.io -o json | " + listItemsCommand},
	},
	{
		File: "instance-manager-staticinstances.json",
		Cmd:  "bash",
		Args: []string{"-c", "set -o pipefail; kubectl get staticinstances.deckhouse.io -o json | " + listItemsCommand},
	},
	{
		File:           "instance-manager-cloud-machine-deployment.txt",
		Cmd:            "bash",
		Args:           []string{"-c", `set -o pipefail; kubectl -n d8-cloud-instance-manager get machinedeployments.machine.sapcloud.io -o json | jq '.items[]'`},
		RequiredModule: "cloud-provider",
	},
	{
		File: "instance-manager-static-machine-deployment.txt",
		Cmd:  "bash",
		Args: []string{"-c", "set -o pipefail; kubectl -n d8-cloud-instance-manager get machinedeployments.cluster.x-k8s.io -o json --ignore-not-found | jq '.items[]'"},
	},
	{
		File: "deckhouse-version.json",
		Cmd:  "bash",
		Args: []string{"-c", `set -o pipefail
kubectl -n d8-system get deployment deckhouse -o json | jq -e '
  (.metadata.annotations | {"core.deckhouse.io/edition", "core.deckhouse.io/version"})
  + ([.spec.template.spec.containers[]? | select(.name == "deckhouse") | {image}][0] // {})'`},
	},
	{
		File: "deckhouse-releases.json",
		Cmd:  "kubectl",
		Args: []string{"get", "deckhousereleases", "-o", "json"},
	},
	{
		File: "deckhouse-logs.json",
		Cmd:  "kubectl",
		Args: []string{"-n", "d8-system", "logs", "-l", "app=deckhouse", "--tail", "3000"},
	},
	{
		File: "instance-manager-capi-controller-manager-logs.txt",
		Cmd:  "kubectl",
		Args: []string{"-n", "d8-cloud-instance-manager", "logs", "-l", "app=capi-controller-manager", "--tail", "3000", "--ignore-errors=true"},
	},
	{
		File: "instance-manager-caps-controller-manager-logs.txt",
		Cmd:  "kubectl",
		Args: []string{"-n", "d8-cloud-instance-manager", "logs", "-l", "app=caps-controller-manager", "--tail", "3000", "--ignore-errors=true"},
	},
	{
		File: "instance-manager-machine-controller-manager.json",
		Cmd:  "bash",
		Args: []string{"-c", "set -o pipefail; kubectl -n d8-cloud-instance-manager get pods -l app=machine-controller-manager -o json | " + listItemsCommand},
	},
	{
		File: "instance-manager-mcm-logs.txt",
		Cmd:  "kubectl",
		Args: []string{"-n", "d8-cloud-instance-manager", "logs", "-l", "app=machine-controller-manager", "--tail=3000", "-c", "controller", "--ignore-errors=true"},
	},
	{
		File: "instance-manager-mcm-cloud-machines.json",
		Cmd:  "bash",
		Args: []string{"-c", "set -o pipefail; kubectl -n d8-cloud-instance-manager get machines.machine.sapcloud.io -o json | " + listItemsCommand},
	},
	{
		File:           "d8-{module-name}-ccm-logs.txt",
		Cmd:            "kubectl",
		Args:           []string{"-n", "d8-{module-name}", "logs", "-l", "app=cloud-controller-manager", "--tail=3000"},
		RequiredModule: "cloud-provider",
	},
	{
		File:           "d8-{module-name}-csi-controller-logs.txt",
		Cmd:            "kubectl",
		Args:           []string{"-n", "d8-{module-name}", "logs", "-l", "app=csi-controller", "--tail=3000"},
		RequiredModule: "cloud-provider",
	},
	{
		File:           "d8-{module-name}-capo-controller-logs.txt",
		Cmd:            "kubectl",
		Args:           []string{"-n", "d8-{module-name}", "logs", "-l", "app=capo-controller-manager", "--tail=3000"},
		RequiredModule: "cloud-provider",
	},
	{
		File: "instance-manager-autoscaler-logs.txt",
		Cmd:  "kubectl",
		Args: []string{"-n", "d8-cloud-instance-manager", "logs", "-l", "app=cluster-autoscaler", "--tail=5000", "-c", "cluster-autoscaler", "--ignore-errors=true"},
	},
	{
		File:           "d8-cert-manager-logs.txt",
		Cmd:            "kubectl",
		Args:           []string{"-n", "d8-cert-manager", "logs", "-l", "app=cert-manager", "--tail=3000", "--ignore-errors=true"},
		RequiredModule: "cert-manager",
	},
	{
		File:           "d8-cert-manager-all-certificate.json",
		Cmd:            "kubectl",
		Args:           []string{"get", "certificate", "-A", "-o", "json", "--ignore-not-found=true"},
		RequiredModule: "cert-manager",
	},
	{
		File: "kube-system-vpa-admission-controller-logs.txt",
		Cmd:  "kubectl",
		Args: []string{"-n", "kube-system", "logs", "-l", "app=vpa-admission-controller", "--tail=3000", "-c", "admission-controller", "--ignore-errors=true"},
	},
	{
		File: "kube-system-vpa-recommender-logs.txt",
		Cmd:  "kubectl",
		Args: []string{"-n", "kube-system", "logs", "-l", "app=vpa-recommender", "--tail=3000", "-c", "recommender", "--ignore-errors=true"},
	},
	{
		File: "kube-system-vpa-updater-logs.txt",
		Cmd:  "kubectl",
		Args: []string{"-n", "kube-system", "logs", "-l", "app=vpa-updater", "--tail=3000", "-c", "updater", "--ignore-errors=true"},
	},
	{
		File: "monitoring-prometheus-logs.txt",
		Cmd:  "kubectl",
		Args: []string{"-n", "d8-monitoring", "logs", "-l", "prometheus=main", "--tail=3000", "-c", "prometheus", "--ignore-errors=true"},
	},
	{
		File: "cluster-alerts.json",
		Cmd:  "bash",
		Args: []string{"-c", "set -o pipefail; kubectl get clusteralerts.deckhouse.io -o json | " + listItemsCommand},
	},
	{
		File: "cluster-bad-pods.txt",
		Cmd:  "bash",
		Args: []string{"-c", `set -o pipefail; kubectl get pod -A -owide | grep -Pv '\s+([1-9]+[\d]*)\/\1\s+' | grep -v 'Completed\|Evicted' | grep -E "^(d8-|kube-system)" || true`},
	},
	{
		File: "security-cluster-authorization-rules.json",
		Cmd:  "bash",
		Args: []string{"-c", "set -o pipefail; kubectl get clusterauthorizationrules.deckhouse.io -A -o json | " + listItemsCommand},
	},
	{
		File: "security-authorization-rules.json",
		Cmd:  "bash",
		Args: []string{"-c", "set -o pipefail; kubectl get authorizationrules.deckhouse.io -A -o json | " + listItemsCommand},
	},
	{
		File: "deckhouse-module-configs.json",
		Cmd:  "kubectl",
		Args: []string{"get", "moduleconfig", "-o", "json"},
	},
	{
		File: licensingArchiveFile,
		Cmd:  "bash",
		Args: []string{"-c", `set -o pipefail
status=0

license=$(kubectl get effectivelicenses.deckhouse.io -o json --ignore-not-found) ||
  { license=; status=1; }

# Reserve exit status 1 for a failed EffectiveLicense query.
# The last-applied configuration can contain a copy of the Secret payload.
metadata_key=$(kubectl -n d8-system get secret cluster-key -o json --ignore-not-found |
  jq '.metadata | del(.annotations["kubectl.kubernetes.io/last-applied-configuration"])') ||
  { metadata_key=; status=2; }

printf '%s\n---\n%s\n' "${metadata_key:-null}" "${license:-null}" || exit 2
exit "$status"`},
	},
	{
		File:           "d8-istio-resources.json",
		Cmd:            "bash",
		Args:           []string{"-c", "set -o pipefail; kubectl -n d8-istio get all -o json | " + listItemsCommand},
		RequiredModule: "istio",
	},
	{
		File:           "d8-istio-custom-resources.json",
		Cmd:            "bash",
		Args:           []string{"-c", collectIstioCustomResources},
		RequiredModule: "istio",
	},
	{
		File:           "d8-istio-envoy-config.json",
		Cmd:            "bash",
		Args:           []string{"-c", `set -o pipefail; kubectl port-forward daemonset/ingressgateway -n d8-istio 15000:15000 & sleep 5; (curl http://localhost:15000/config_dump?include_eds=true | jq 'del(.configs[6].dynamic_active_secrets)' && kill $!) || { kill $!; exit 0; }`},
		RequiredModule: "istio",
	},
	{
		File:           "d8-istio-system-logs.txt",
		Cmd:            "bash",
		Args:           []string{"-c", `kubectl -n d8-istio logs -l app=istiod || true`},
		RequiredModule: "istio",
	},
	{
		File:           "d8-istio-ingress-logs.txt",
		Cmd:            "bash",
		Args:           []string{"-c", `kubectl -n d8-istio logs daemonset/ingressgateway || true`},
		RequiredModule: "istio",
	},
	{
		File:           "d8-istio-users-logs.txt",
		Cmd:            "bash",
		Args:           []string{"-c", `set -o pipefail; kubectl get pods --all-namespaces -o jsonpath='{range .items[?(@.metadata.annotations.istio\.io/rev)]}{.metadata.namespace}{" "}{.metadata.name}{" "}{.spec.containers[*].name}{"\n"}{end}' | awk '/istio-proxy/ {print $0}' | shuf -n 1 | while read namespace pod_name containers; do echo "Collecting logs from istio-proxy in Pod $pod_name (Namespace: $namespace)"; kubectl logs "$pod_name" -n "$namespace" -c istio-proxy; done`},
		RequiredModule: "istio",
	},
	{
		File:           "network-cni-cilium-health-status.txt",
		Cmd:            "bash",
		Args:           []string{"-c", `set -o pipefail; kubectl -n d8-cni-cilium exec $(kubectl -n d8-cni-cilium get pod -o name | grep agent | head -n 1) -c cilium-agent -- cilium-health status`},
		RequiredModule: "cni-cilium",
	},
	{
		File: "kube-system-audit-policy.json",
		Cmd:  "kubectl",
		Args: []string{"-n", "kube-system", "get", "secrets", "audit-policy", "-o", "json", "--ignore-not-found=true"},
	},
	{
		File: "kube-system-control-plane-manager-logs.txt",
		Cmd:  "kubectl",
		Args: []string{"-n", "kube-system", "logs", "-l", "app=d8-control-plane-manager", "--tail=3000", "--ignore-errors=true"},
	},
	{
		File: "kube-system-etcd-logs.txt",
		Cmd:  "kubectl",
		Args: []string{"-n", "kube-system", "logs", "-l", "component=etcd", "--tail=3000", "--ignore-errors=true"},
	},
	{
		File: "kube-system-kube-apiserver-logs.txt",
		Cmd:  "kubectl",
		Args: []string{"-n", "kube-system", "logs", "-l", "component=kube-apiserver", "--tail=3000", "--ignore-errors=true"},
	},
	{
		File: "kube-system-kube-controller-manager-logs.txt",
		Cmd:  "kubectl",
		Args: []string{"-n", "kube-system", "logs", "-l", "component=kube-controller-manager", "--tail=3000", "--ignore-errors=true"},
	},
	{
		File: "kube-system-kube-scheduler-logs.txt",
		Cmd:  "kubectl",
		Args: []string{"-n", "kube-system", "logs", "-l", "component=kube-scheduler", "--tail=3000", "--ignore-errors=true"},
	},
	{
		File: "kube-system-kube-dns-logs.txt",
		Cmd:  "kubectl",
		Args: []string{"-n", "kube-system", "logs", "-l", "k8s-app=kube-dns", "--tail=3000", "--ignore-errors=true"},
	},
	{
		File: "monitoring-prometheusremotewrites.json",
		Cmd:  "kubectl",
		Args: []string{"get", "prometheusremotewrites", "-A", "-o", "json", "--ignore-not-found=true"},
	},
	{
		File: "other-mutatingwebhookconfigurations.json",
		Cmd:  "kubectl",
		Args: []string{"get", "mutatingwebhookconfigurations.admissionregistration.k8s.io", "-o", "json"},
	},
	{
		File: "other-validatingwebhookconfigurations.json",
		Cmd:  "kubectl",
		Args: []string{"get", "validatingwebhookconfigurations.admissionregistration.k8s.io", "-o", "json"},
	},
	{
		File: "other-storage-deckhouse-io-terminating.txt",
		Cmd:  "bash",
		Args: []string{"-c", `set -o pipefail; kubectl get $(kubectl api-resources --api-group=storage.deckhouse.io --verbs=list -o name | paste -sd, -) --ignore-not-found -A --chunk-size=200 -o json | jq -r '.items[] | select(.apiVersion == "storage.deckhouse.io/v1alpha1") | select(.metadata.deletionTimestamp != null) | "[\(.kind)] \(.metadata.namespace // "-")/\(.metadata.name)"'`},
	},
	{
		File: "network-ingressnginxcontrollers.json",
		Cmd:  "kubectl",
		Args: []string{"get", "ingressnginxcontrollers.deckhouse.io", "-o", "json", "--ignore-not-found=true"},
	},
	{
		File: "cluster-crd.json",
		Cmd:  "bash",
		Args: []string{"-c", `set -o pipefail; kubectl get customresourcedefinitions -o json | jq 'del(.items[].spec.versions[].schema)'`},
	},
	{
		File:           "d8-virtualization-dvcr-logs.txt",
		Cmd:            "kubectl",
		Args:           []string{"-n", "d8-virtualization", "logs", "-l", "app=dvcr", "--tail=3000", "--ignore-errors=true"},
		RequiredModule: "virtualization",
	},
	{
		File:           "d8-virtualization-virt-controller-logs.txt",
		Cmd:            "kubectl",
		Args:           []string{"-n", "d8-virtualization", "logs", "-l", "kubevirt.internal.virtualization.deckhouse.io=virt-controller", "--tail=3000", "--ignore-errors=true"},
		RequiredModule: "virtualization",
	},
	{
		File:           "d8-virtualization-controller-logs.txt",
		Cmd:            "kubectl",
		Args:           []string{"-n", "d8-virtualization", "logs", "-l", "app=virtualization-controller", "--tail=3000", "--ignore-errors=true"},
		RequiredModule: "virtualization",
	},
}
