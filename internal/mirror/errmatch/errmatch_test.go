/*
Copyright 2026 Flant JSC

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

package errmatch

import (
	"errors"
	"fmt"
	"net"
	"syscall"
	"testing"

	"github.com/google/go-containerregistry/pkg/v1/remote/transport"
	"github.com/stretchr/testify/assert"
)

func TestIsNetworkError(t *testing.T) {
	assert.False(t, IsNetworkError(syscall.ENOENT))
	assert.True(t, IsNetworkError(&net.OpError{Op: "dial", Net: "unix", Err: syscall.ENOENT}))
	assert.True(t, IsNetworkError(fmt.Errorf("dial: %w", syscall.ECONNRESET)))
	assert.False(t, IsNetworkError(errors.New("unexpected failure")))
}

func TestIsImageNotFound_TypedError(t *testing.T) {
	err := &transport.Error{
		StatusCode: 404,
		Errors:     []transport.Diagnostic{{Code: transport.ManifestUnknownErrorCode, Message: "manifest unknown"}},
	}
	assert.True(t, IsImageNotFound(err))
}

func TestIsImageNotFound_WrappedTypedError(t *testing.T) {
	inner := &transport.Error{
		StatusCode: 404,
		Errors:     []transport.Diagnostic{{Code: transport.ManifestUnknownErrorCode}},
	}
	assert.True(t, IsImageNotFound(fmt.Errorf("get manifest: %w", inner)))
}

func TestIsImageNotFound_FallbackString(t *testing.T) {
	assert.True(t, IsImageNotFound(errors.New("MANIFEST_UNKNOWN: not found")))
	assert.True(t, IsImageNotFound(errors.New("404 Not Found")))
}

func TestIsImageNotFound_Negative(t *testing.T) {
	assert.False(t, IsImageNotFound(errors.New("some other error")))
	assert.False(t, IsImageNotFound(nil))
}

func TestIsRepoNotFound_TypedError(t *testing.T) {
	err := &transport.Error{
		StatusCode: 404,
		Errors:     []transport.Diagnostic{{Code: transport.NameUnknownErrorCode, Message: "repository name not known"}},
	}
	assert.True(t, IsRepoNotFound(err))
}

func TestIsRepoNotFound_WrappedTypedError(t *testing.T) {
	inner := &transport.Error{
		StatusCode: 404,
		Errors:     []transport.Diagnostic{{Code: transport.NameUnknownErrorCode}},
	}
	assert.True(t, IsRepoNotFound(fmt.Errorf("check repo: %w", inner)))
}

func TestIsRepoNotFound_FallbackString(t *testing.T) {
	assert.True(t, IsRepoNotFound(errors.New("NAME_UNKNOWN: repo")))
}

func TestIsRepoNotFound_Negative(t *testing.T) {
	assert.False(t, IsRepoNotFound(errors.New("some other error")))
	assert.False(t, IsRepoNotFound(nil))
}

func TestIsAccessDenied_TypedStatus(t *testing.T) {
	assert.True(t, IsAccessDenied(&transport.Error{StatusCode: 401}))
	assert.True(t, IsAccessDenied(&transport.Error{StatusCode: 403}))
}

func TestIsAccessDenied_TypedCode(t *testing.T) {
	unauthorized := &transport.Error{
		StatusCode: 401,
		Errors:     []transport.Diagnostic{{Code: transport.UnauthorizedErrorCode, Message: "authentication required"}},
	}
	assert.True(t, IsAccessDenied(fmt.Errorf("failed to list tags: %w", unauthorized)))

	denied := &transport.Error{
		StatusCode: 403,
		Errors:     []transport.Diagnostic{{Code: transport.DeniedErrorCode, Message: "requested access to the resource is denied"}},
	}
	assert.True(t, IsAccessDenied(fmt.Errorf("get manifest: %w", denied)))
}

func TestIsAccessDenied_FallbackString(t *testing.T) {
	assert.True(t, IsAccessDenied(errors.New("GET https://r/v2/x/tags/list: UNAUTHORIZED: authentication required")))
	assert.True(t, IsAccessDenied(errors.New("DENIED: requested access to the resource is denied")))
	assert.True(t, IsAccessDenied(errors.New("unexpected status code 401 Unauthorized")))
	assert.True(t, IsAccessDenied(errors.New("unexpected status code 403 Forbidden")))
}

func TestIsAccessDenied_Negative(t *testing.T) {
	notFound := &transport.Error{
		StatusCode: 404,
		Errors:     []transport.Diagnostic{{Code: transport.NameUnknownErrorCode}},
	}
	assert.False(t, IsAccessDenied(notFound))
	assert.False(t, IsAccessDenied(errors.New("NAME_UNKNOWN: repository name not known to registry")))
	assert.False(t, IsAccessDenied(errors.New("connection reset by peer")))
	assert.False(t, IsAccessDenied(nil))
}
