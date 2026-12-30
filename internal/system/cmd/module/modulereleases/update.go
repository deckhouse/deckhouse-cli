package modulereleases

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sort"

	"github.com/Masterminds/semver/v3"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/dynamic"

	constants "github.com/deckhouse/deckhouse-cli/internal/system/cmd/module/const"
)

const applyNowAnnotation = "packages.deckhouse.io/apply-now"

type UpdateAction string

const (
	Approve  UpdateAction = "approve"
	ApplyNow UpdateAction = "apply-now"
)

// Only decode the fields needed for an update. The controller already resolves
// repository, channel and compatibility constraints into status.update.
type moduleUpdate struct {
	Spec struct {
		PackageVersion        string `json:"packageVersion"`
		PackageRepositoryName string `json:"packageRepositoryName"`
	} `json:"spec"`
	Status struct {
		CurrentVersion struct {
			Version string `json:"version"`
		} `json:"currentVersion"`
		Update struct {
			AutomaticVersion string   `json:"automaticVersion"`
			Plan             []string `json:"plan"`
		} `json:"update"`
	} `json:"status"`
}

func updateVersions(obj *unstructured.Unstructured, action UpdateAction) ([]string, error) {
	var m moduleUpdate
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, &m); err != nil {
		return nil, fmt.Errorf("read Module %q update: %w", obj.GetName(), err)
	}

	if m.Spec.PackageRepositoryName == "embedded" || obj.GetAnnotations()["packages.deckhouse.io/dev-mode"] == "true" {
		return nil, nil
	}

	current, err := semver.NewVersion(m.Status.CurrentVersion.Version)
	if err != nil {
		return nil, nil
	}

	target := m.Spec.PackageVersion

	selected, err := semver.NewVersion(target)
	if err != nil {
		return nil, nil
	}

	update := m.Status.Update
	if auto, e := semver.NewVersion(update.AutomaticVersion); e == nil && auto.GreaterThan(selected) {
		target, selected = update.AutomaticVersion, auto
	}
	// A manual selection changes the desired version directly. Never skip
	// intermediate compatibility steps or override an in-flight upgrade.
	if action == Approve {
		if selected.GreaterThan(current) || len(update.Plan) == 0 {
			return nil, nil
		}

		next, e := semver.NewVersion(update.Plan[0])
		if e != nil || !next.GreaterThan(current) {
			return nil, nil
		}

		return update.Plan[:1], nil
	}
	// apply-now is an inclusive ceiling, independent of manual approval.
	limit, _ := semver.NewVersion(obj.GetAnnotations()[applyNowAnnotation])

	var versions []string

	for _, raw := range append([]string{target}, update.Plan...) {
		v, e := semver.NewVersion(raw)
		if e != nil || !v.GreaterThan(current) || (limit != nil && !v.GreaterThan(limit)) || slices.Contains(versions, raw) {
			continue
		}

		versions = append(versions, raw)
	}

	return versions, nil
}

// UpdateModule reports whether it changed the selected version or update limit.
func UpdateModule(ctx context.Context, modules dynamic.ResourceInterface, name, version string, action UpdateAction) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, constants.DefaultAPITimeout)
	defer cancel()

	obj, err := modules.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return false, fmt.Errorf("get Module: %w", err)
	}
	// Repeating an already satisfied request is a successful no-op. It must
	// not trigger a write to a stale legacy release.
	switch action {
	case Approve:
		selected, _, err := unstructured.NestedString(obj.Object, "spec", "packageVersion")
		if err != nil {
			return false, fmt.Errorf("read spec.packageVersion: %w", err)
		}

		if selected != "" && NormalizeVersion(selected) == NormalizeVersion(version) {
			return false, nil
		}
	case ApplyNow:
		limit, limitErr := semver.NewVersion(obj.GetAnnotations()[applyNowAnnotation])

		requested, versionErr := semver.NewVersion(version)
		if limitErr == nil && versionErr == nil && !requested.GreaterThan(limit) {
			return false, nil
		}
	}

	versions, err := updateVersions(obj, action)
	if err != nil {
		return false, err
	}

	if len(versions) == 0 {
		return false, fmt.Errorf("Module %q has no pending versions for %s", name, action)
	}

	i := slices.IndexFunc(versions, func(v string) bool { return NormalizeVersion(v) == NormalizeVersion(version) })
	if i < 0 {
		return false, fmt.Errorf("cannot %s %s for Module %q, available versions: %v", action, version, name, versions)
	}
	// Guard against a concurrent plan or spec change between GET and PATCH.
	metadata := map[string]any{"resourceVersion": obj.GetResourceVersion()}
	patch := map[string]any{"metadata": metadata}

	switch action {
	case Approve:
		patch["spec"] = map[string]string{"packageVersion": versions[i]}
	case ApplyNow:
		metadata["annotations"] = map[string]string{applyNowAnnotation: versions[i]}
	default:
		return false, fmt.Errorf("unknown update action %q", action)
	}

	data, err := json.Marshal(patch)
	if err != nil {
		return false, fmt.Errorf("encode Module patch: %w", err)
	}

	_, err = modules.Patch(ctx, name, types.MergePatchType, data, metav1.PatchOptions{})
	if err != nil {
		return false, fmt.Errorf("patch Module %q: %w", name, err)
	}

	return true, nil
}

func CompleteUpdates(ctx context.Context, modules dynamic.ResourceInterface, name string, action UpdateAction) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, constants.DefaultAPITimeout)
	defer cancel()

	if name != "" {
		obj, err := modules.Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return nil, fmt.Errorf("get Module %q: %w", name, err)
		}

		return updateVersions(obj, action)
	}

	list, err := modules.List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, fmt.Errorf("list Modules: %w", err)
	}

	var names []string

	for i := range list.Items {
		obj := &list.Items[i]

		versions, err := updateVersions(obj, action)
		if err != nil {
			return nil, err
		}

		if len(versions) > 0 {
			names = append(names, obj.GetName())
		}
	}

	sort.Strings(names)

	return names, nil
}
