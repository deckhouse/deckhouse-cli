// Package licensing describes the cluster-scoped Deckhouse licensing API.
package licensing

import (
	"errors"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const EffectiveLicenseName = "deckhouse-platform"

var (
	EffectiveLicenses = schema.GroupVersionResource{Group: "deckhouse.io", Version: "v1alpha1", Resource: "effectivelicenses"}
	ClusterLicenses   = schema.GroupVersionResource{Group: "deckhouse.io", Version: "v1alpha1", Resource: "clusterlicenses"}
)

func DecodeStatus(obj *unstructured.Unstructured, dest any) error {
	// Only decode status. Raw API objects and conversion errors can contain private data.
	status, found, err := unstructured.NestedFieldNoCopy(obj.Object, "status")
	if err != nil {
		return errors.New("cannot read license status field")
	}

	if !found || status == nil {
		return nil
	}

	fields, ok := status.(map[string]any)
	if !ok {
		return errors.New("status is not an object")
	}

	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(fields, dest); err != nil {
		return errors.New("cannot decode license status")
	}

	return nil
}

type Condition struct {
	Type   string `json:"type"`
	Status string `json:"status"`
	Reason string `json:"reason"`
}

type KeyStatus struct {
	Superseded bool        `json:"superseded"`
	Accepted   *bool       `json:"accepted"`
	Conditions []Condition `json:"conditions"`
	Records    []struct {
		ID       string `json:"id"`
		Type     string `json:"type"`
		Accepted *bool  `json:"accepted"`
		Reason   string `json:"reason"`
	} `json:"records"`
}

type EffectiveStatus struct {
	RegistrationRequest string `json:"registrationRequest"`
	Limits              struct {
		Values map[string]int64 `json:"values"`
	} `json:"limits"`
	Compliance struct {
		State  string `json:"state"`
		Reason string `json:"reason"`
		Since  string `json:"since"`
	} `json:"compliance"`
	Licensed    *bool               `json:"licensed"`
	Key         *EffectiveKey       `json:"key"`
	Consumption *ClusterConsumption `json:"consumption"`
	Nodes       []struct {
		Name        string `json:"name"`
		Billing     string `json:"billing"`
		Reservation string `json:"reservation"`
		VCPU        int64  `json:"vCPU"`
	} `json:"nodes"`
	Allocation struct {
		Servers    MetricAllocation `json:"servers"`
		VCPU       MetricAllocation `json:"vCPU"`
		Cores      MetricAllocation `json:"cores"`
		Unlicensed struct {
			Nodes int64 `json:"nodes"`
			VCPU  int64 `json:"vCPU"`
		} `json:"unlicensed"`
	} `json:"allocation"`
	UncoveredSince  string       `json:"uncoveredSince"`
	OverLimitSince  string       `json:"overLimitSince"`
	OverLimitEndsAt string       `json:"overLimitEndsAt"`
	Conditions      []Condition  `json:"conditions"`
	AutoRenewal     *AutoRenewal `json:"autoRenewal"`
}

type ClusterConsumption struct {
	Cores     int64  `json:"cores"`
	Servers   int64  `json:"servers"`
	VCPU      int64  `json:"vCPU"`
	FreeNodes *int64 `json:"freeNodes"`
}

type MetricAllocation struct {
	Used  int64 `json:"used"`
	Limit int64 `json:"limit"`
}

type EffectiveKey struct {
	Name       string `json:"name"`
	ValidUntil string `json:"validUntil"`
	GraceDays  *int64 `json:"graceDays"`
}

type AutoRenewal struct {
	State           string `json:"state"`
	TokenSource     string `json:"tokenSource"`
	LastSuccessTime string `json:"lastSuccessTime"`
	NextAttemptTime string `json:"nextAttemptTime"`
	LastError       struct {
		Code string `json:"code"`
	} `json:"lastError"`
}
