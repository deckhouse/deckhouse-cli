package service

import (
	"archive/tar"
	"bytes"
	"fmt"
	"io"
)

type deckhouseReleaseReader struct {
	versionReader *bytes.Buffer
}

func (rr *deckhouseReleaseReader) untarMetadata(rc io.Reader) error {
	tr := tar.NewReader(rc)

	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			// end of archive
			return nil
		}

		if err != nil {
			return fmt.Errorf("read metadata archive entry: %w", err)
		}

		switch hdr.Name {
		case "version.json":
			_, err = io.Copy(rr.versionReader, tr)
			if err != nil {
				return fmt.Errorf("copy archive entry: %w", err)
			}

		default:
			continue
		}
	}
}
