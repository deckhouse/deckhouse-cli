/*
Copyright 2025 Flant JSC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package validation

import (
	"context"
	"fmt"

	"github.com/google/go-containerregistry/pkg/v1/random"

	"github.com/deckhouse/deckhouse/pkg/registry"
)

// CheckWrite uses the same scoped client as publication. Keep the synthetic
// tag because some registries reject deletion.
func CheckWrite(ctx context.Context, target registry.Client) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	syntheticImage, err := random.Image(512, 1)
	if err != nil {
		return fmt.Errorf("Generate random image: %w", err)
	}

	// We do not delete uploaded synthetic image, not all registries are set up to take DELETE requests kindly
	if err = target.PushImage(ctx, "d8WriteCheck", syntheticImage); err != nil {
		return fmt.Errorf("check repository write access: %w", err)
	}

	return nil
}
