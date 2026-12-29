package image

import (
	"fmt"
	"io"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/partial"
)

// go-containerregistry's layout writer calls Compressed before checking the
// local blob's digest path and size. Defer the GET until the writer actually
// reads the layer. On a cache hit it only calls Close.
type lazyLayer struct{ v1.Layer }

func (l lazyLayer) Compressed() (io.ReadCloser, error) {
	return &layerReader{layer: l.Layer}, nil
}

type layerReader struct {
	layer  v1.Layer
	stream io.ReadCloser
}

func (r *layerReader) Read(p []byte) (int, error) {
	if r.stream == nil {
		stream, err := r.layer.Compressed()
		if err != nil {
			return 0, fmt.Errorf("open compressed layer: %w", err)
		}

		r.stream = stream
	}

	return r.stream.Read(p)
}

func (r *layerReader) Close() error {
	if r.stream == nil {
		return nil
	}

	if err := r.stream.Close(); err != nil {
		return fmt.Errorf("close compressed layer: %w", err)
	}

	return nil
}

type lazyImage struct{ v1.Image }

func (img lazyImage) Layers() ([]v1.Layer, error) {
	layers, err := img.Image.Layers()
	if err != nil {
		return nil, fmt.Errorf("list image layers: %w", err)
	}

	result := make([]v1.Layer, len(layers))
	for i, layer := range layers {
		result[i] = lazyLayer{layer}
	}

	return result, nil
}

func (img lazyImage) Descriptor() (*v1.Descriptor, error) {
	desc, err := partial.Descriptor(img.Image)
	if err != nil {
		return nil, fmt.Errorf("get image descriptor: %w", err)
	}

	return desc, nil
}

// The layout writer walks multi-platform indexes recursively.
type index = v1.ImageIndex

type lazyIndex struct{ index }

func (idx lazyIndex) Image(h v1.Hash) (v1.Image, error) {
	img, err := idx.index.Image(h)
	if err != nil {
		return nil, fmt.Errorf("get image %s from index: %w", h, err)
	}

	return lazyImage{img}, nil
}

func (idx lazyIndex) ImageIndex(h v1.Hash) (v1.ImageIndex, error) {
	child, err := idx.index.ImageIndex(h)
	if err != nil {
		return nil, fmt.Errorf("get nested index %s: %w", h, err)
	}

	return lazyIndex{child}, nil
}

func (idx lazyIndex) Descriptor() (*v1.Descriptor, error) {
	desc, err := partial.Descriptor(idx.index)
	if err != nil {
		return nil, fmt.Errorf("get index descriptor: %w", err)
	}

	return desc, nil
}

// Preserve the layout writer's fallback for non-image descriptors.
func (idx lazyIndex) Blob(h v1.Hash) (io.ReadCloser, error) {
	switch src := idx.index.(type) {
	case interface {
		Layer(digest v1.Hash) (v1.Layer, error)
	}:
		layer, err := src.Layer(h)
		if err != nil {
			return nil, fmt.Errorf("get layer %s from index: %w", h, err)
		}

		return lazyLayer{layer}.Compressed()
	case interface {
		Blob(digest v1.Hash) (io.ReadCloser, error)
	}:
		blob, err := src.Blob(h)
		if err != nil {
			return nil, fmt.Errorf("get blob %s from index: %w", h, err)
		}

		return blob, nil
	default:
		return nil, fmt.Errorf("index cannot supply blob %s", h)
	}
}
