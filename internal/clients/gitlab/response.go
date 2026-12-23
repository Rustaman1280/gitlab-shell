package gitlab

import (
	"encoding/json"
	"errors"
	"net/http"

	"gitlab.com/gitlab-org/gitlab-shell/v14/client"
)

// ParseJSON decodes a successful (2xx or non-redirect 3xx) HTTP response body
// into dst, or returns a *client.APIError describing the failure. It delegates
// error and redirect responses to client.ParseError so that StatusCode,
// System error classification, and 429 rate-limit message parsing match the
// legacy client package:
//
//   - 429 with {"message":"…"} or {"message":{"error":"…"}} → *client.APIError with StatusCode 429, System: false
//   - 4xx/5xx with a JSON {"message":"…"} body → *client.APIError{Msg: message, StatusCode: N, System: IsSystemErrorStatus(N)}
//   - 4xx/5xx with no decodable message       → *client.APIError{Msg: "Internal API error (N)", StatusCode: N, System: IsSystemErrorStatus(N)}
//   - 2xx/300 with non-JSON body              → errors.New("parsing failed")
func ParseJSON(resp *http.Response, dst any) error {
	if err := client.ParseError(resp); err != nil {
		return err
	}
	if err := json.NewDecoder(resp.Body).Decode(dst); err != nil {
		return errors.New("parsing failed")
	}
	return nil
}
