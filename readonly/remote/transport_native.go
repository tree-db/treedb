//go:build !js

package remote

import "net/http"

func defaultTransport() http.RoundTripper { return http.DefaultTransport }
