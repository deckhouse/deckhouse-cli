// Copyright 2026 Flant JSC
// SPDX-License-Identifier: Apache-2.0

// Package testkit provides fixtures and assertions shared by mirror tests.
package testkit

import (
	"archive/tar"
	"encoding/json"
	"errors"
	"io"
	"path"
	"testing"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/types"
	"github.com/stretchr/testify/require"

	"github.com/deckhouse/deckhouse-cli/internal/mirror/archive"
	regimage "github.com/deckhouse/deckhouse-cli/pkg/registry/image"
)

// Descriptor captures the identity and destination of an archived manifest.
type Descriptor struct {
	Index     string
	Tag       string
	Digest    v1.Hash
	MediaType types.MediaType
}

// Descriptors reads each layout index in archive order, including chunked bundles.
func Descriptors(t testing.TB, filename string) []Descriptor {
	t.Helper()

	file, err := archive.Open(filename)
	require.NoError(t, err)

	defer file.Close()

	var result []Descriptor

	reader := tar.NewReader(file)
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			return result
		}

		require.NoError(t, err)

		if path.Base(header.Name) != "index.json" {
			continue
		}

		var index v1.IndexManifest
		require.NoError(t, json.NewDecoder(reader).Decode(&index))

		for _, entry := range index.Manifests {
			result = append(result, Descriptor{
				Index:     header.Name,
				Tag:       entry.Annotations[regimage.AnnotationImageShortTag],
				Digest:    entry.Digest,
				MediaType: entry.MediaType,
			})
		}
	}
}
