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

package download

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/deckhouse/deckhouse/pkg/registry/client"

	metadata "github.com/deckhouse/deckhouse-cli/internal/mirror/oci/images"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/util/retry"
	"github.com/deckhouse/deckhouse-cli/internal/mirror/util/retry/task"
)

// ExtraImage holds information about an extra image to pull
type ExtraImage struct {
	// Name is the extra image name (e.g., "scanner", "enforcer")
	Name string
	// Tag is the image tag
	Tag string
	// FullRef is the full image reference for pulling
	FullRef string
}

const ExtraImageAttempts = 5

// ExtraDiscovery reads version metadata through a scoped registry service.
// A missing version or file is optional. Stream failures must be retried.
type ExtraDiscovery struct {
	GetImage   ImageGetter
	Logger     retry.Logger
	RetryDelay time.Duration
}

func (d ExtraDiscovery) Find(ctx context.Context, name, prefix string, versions []string) (map[string][]ExtraImage, error) {
	// Map of extra-name -> list of images to pull
	extraImages := make(map[string][]ExtraImage)

	for _, version := range versions {
		// Skip digest references
		if strings.Contains(version, "@sha256:") {
			continue
		}

		tag := version
		if _, suffix, ok := strings.Cut(version, ":"); ok {
			tag = suffix
		}

		extraImagesJSON, err := d.read(ctx, name, tag)
		if err != nil {
			return nil, err
		}

		// No extra_images.json in this version
		if extraImagesJSON == nil {
			continue
		}

		for imageName, tagValue := range extraImagesJSON {
			var imageTag string

			switch v := tagValue.(type) {
			case float64:
				imageTag = fmt.Sprintf("%.0f", v)
			case int:
				imageTag = strconv.Itoa(v)
			case string:
				imageTag = v
			default:
				continue
			}

			fullImagePath := prefix + "/" + imageName + ":" + imageTag

			extraImages[imageName] = append(extraImages[imageName], ExtraImage{
				Name:    imageName,
				Tag:     imageTag,
				FullRef: fullImagePath,
			})
		}
	}

	return extraImages, nil
}

func (d ExtraDiscovery) read(ctx context.Context, name, tag string) (map[string]any, error) {
	var result map[string]any

	err := retry.RunTask(ctx, d.Logger, fmt.Sprintf("Reading extra_images.json of %s:%s", name, tag),
		task.WithConstantRetries(ExtraImageAttempts, d.RetryDelay, func(ctx context.Context) error {
			img, err := d.GetImage(ctx, tag)
			if errors.Is(err, client.ErrImageNotFound) {
				return nil
			}

			if err != nil {
				return fmt.Errorf("get extra images list: %w", err)
			}

			data, err := metadata.ReadExtraImages(img)
			if errors.Is(err, metadata.ErrNoExtraImages) {
				return nil
			}

			if err != nil {
				return fmt.Errorf("decode extra image metadata: %w", err)
			}

			result = data

			return nil
		}))
	if err != nil {
		return nil, fmt.Errorf("read extra images metadata: %w", err)
	}

	return result, nil
}
