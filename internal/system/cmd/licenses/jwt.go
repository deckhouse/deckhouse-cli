package licenses

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	requestType = "deckhouse-cluster-license+jwt"
	keyType     = "deckhouse-license-key+jwt"
)

// Only inspect the type and naming claims. The controller verifies the signature.
func tokenPrefix(token, want string) (string, error) {
	parts := strings.SplitN(token, ".", 4)

	invalid := errors.New("invalid licensing JWT")
	if len(parts) != 3 || parts[2] == "" {
		return "", invalid
	}

	decode := func(part string, dst any) bool {
		data, err := base64.RawURLEncoding.DecodeString(part)
		return err == nil && json.Unmarshal(data, dst) == nil
	}

	var header struct {
		Type string `json:"typ"`
	}
	if !decode(parts[0], &header) {
		return "", invalid
	}

	if header.Type == requestType && want == keyType {
		return "", errors.New("это файл данных кластера, а не ключ")
	}

	if header.Type != want {
		return "", fmt.Errorf("unexpected JWT type, expected %s", want)
	}

	var claims struct {
		ClusterID string `json:"cluster_id"`
		JTI       string `json:"jti"`
	}
	if !decode(parts[1], &claims) {
		return "", invalid
	}

	id, claim := claims.JTI, "jti"
	if want == requestType {
		id, claim = claims.ClusterID, "cluster_id"
	}

	if len(id) < 8 || len(validation.IsDNS1123Label(id[:8])) != 0 {
		return "", fmt.Errorf("invalid JWT %s prefix", claim)
	}

	return id[:8], nil
}

func exportRequest(w io.Writer, token, path string, now time.Time) error {
	if token == "" {
		return errors.New("cluster registration request is not ready yet")
	}

	if path == "" {
		if _, err := fmt.Fprintln(w, token); err != nil {
			return fmt.Errorf("write cluster data: %w", err)
		}

		return nil
	}

	if info, err := os.Stat(path); err == nil && info.IsDir() {
		prefix, err := tokenPrefix(token, requestType)
		if err != nil {
			return err
		}

		path = filepath.Join(path, fmt.Sprintf("deckhouse-cluster-%s-%s.jwt", prefix, now.Format("20060102")))
	}

	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return fmt.Errorf("create cluster data file: %w", err)
	}

	_, err = f.WriteString(token)

	closeErr := f.Close()
	if err != nil || closeErr != nil {
		_ = os.Remove(path)
		return errors.Join(err, closeErr)
	}

	if _, err = fmt.Fprintln(w, path); err != nil {
		return fmt.Errorf("print cluster data path: %w", err)
	}

	return nil
}
