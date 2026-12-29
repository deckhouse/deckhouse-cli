package licensing

import (
	"context"
	"errors"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"
)

// APIError omits server messages, which may contain a submitted license key.
func APIError(message string, err error) error {
	var status apierrors.APIStatus
	switch {
	case errors.Is(err, context.Canceled):
		return fmt.Errorf("%s: %w", message, context.Canceled)
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("%s: %w", message, context.DeadlineExceeded)
	case errors.As(err, &status) && status.Status().Code != 0:
		return fmt.Errorf("%s (HTTP %d)", message, status.Status().Code)
	default:
		return errors.New(message)
	}
}

func VisitKeys(ctx context.Context, resource dynamic.ResourceInterface, visit func(string, KeyStatus)) error {
	options := metav1.ListOptions{Limit: 100}
	for {
		page, err := resource.List(ctx, options)
		if err != nil {
			if apierrors.IsForbidden(err) {
				return errors.New("no permission to list clusterlicenses.deckhouse.io")
			}

			return APIError("unable to list clusterlicenses.deckhouse.io", err)
		}

		for i := range page.Items {
			var key KeyStatus
			if err := DecodeStatus(&page.Items[i], &key); err != nil {
				return errors.New("invalid ClusterLicense status")
			}

			visit(page.Items[i].GetName(), key)
		}

		options.Continue = page.GetContinue()
		if options.Continue == "" {
			return nil
		}
	}
}

type effectiveKey struct{}

// WithEffective shares the banner's successful lookup with the current command.
func WithEffective(ctx context.Context, obj *unstructured.Unstructured) context.Context {
	return context.WithValue(ctx, effectiveKey{}, obj)
}

func GetEffective(ctx context.Context, client dynamic.Interface) (*unstructured.Unstructured, error) {
	if obj, ok := ctx.Value(effectiveKey{}).(*unstructured.Unstructured); ok {
		return obj, nil
	}

	obj, err := client.Resource(EffectiveLicenses).Get(ctx, EffectiveLicenseName, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("get EffectiveLicense: %w", err)
	}

	return obj, nil
}
