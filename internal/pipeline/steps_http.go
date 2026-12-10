package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/attisvalentin/supacraft/internal/tenant"
)

const (
	maxHTTPResponseBody = 10 * 1024 * 1024 // 10 MB

	// defaultHTTPAttemptTimeout bounds one attempt of a plain http.request
	// step without an explicit timeout, so a slow endpoint fails the attempt
	// instead of tying up the request for the whole pipeline deadline.
	defaultHTTPAttemptTimeout = 10 * time.Second
	// settlementHTTPAttemptTimeout is the tighter per-attempt bound inside a
	// settlement: the latency budget is shared by the three payment attempts.
	settlementHTTPAttemptTimeout = 2 * time.Second
	// settlementHTTPRetries is the number of extra attempts inside a
	// settlement (three attempts total). Three consecutive timeouts therefore
	// end the payment step and the settlement fails fast, releasing the
	// connection and (in the commit phase) the transaction.
	settlementHTTPRetries = 2
	// maxHTTPRetries caps step.retries so a misconfigured step cannot hammer
	// a gateway or hold a settlement for minutes.
	maxHTTPRetries        = 3
	defaultHTTPRetryDelay = 250 * time.Millisecond
	settlementRetryDelay  = 100 * time.Millisecond
	// settlementMaxResponseBody keeps a payment answer small; payment
	// responses are JSON receipts, never bulk payloads.
	settlementMaxResponseBody = 1 << 20 // 1 MB
)

var validHTTPMethods = map[string]bool{
	"GET": true, "POST": true, "PUT": true, "PATCH": true, "DELETE": true,
}

// ExecuteHTTPRequest calls an external HTTP API with a per-attempt timeout
// and bounded retries for transient failures (timeout, connection error,
// 5xx, 429).
//
// A repeated non-GET call must be safe to submit twice, so every attempt of a
// retried call carries one Idempotency-Key: the step's own key, or a key a
// settlement mints once per logical step and records in its ledger before
// the request leaves the process. Without a key a non-GET is never retried
// (a retry after an ambiguous timeout could submit the payment twice); inside
// a settlement the same key is reused across attempts and takeovers, so a
// recovered settlement finds the payment instead of making it again.
func ExecuteHTTPRequest(ctx context.Context, step *tenant.FunctionStep, pCtx *PipelineContext, deps *StepDeps) error {
	method := strings.ToUpper(strings.TrimSpace(step.HTTPMethod))
	if method == "" {
		return fmt.Errorf("http.request: method is required")
	}
	if !validHTTPMethods[method] {
		return fmt.Errorf("http.request: invalid method %q (must be GET, POST, PUT, PATCH, or DELETE)", method)
	}

	rawURL, err := resolveStringValue(step.URL, pCtx)
	if err != nil {
		return fmt.Errorf("http.request: url interpolation failed: %w", err)
	}
	if rawURL == "" {
		return fmt.Errorf("http.request: url is required")
	}

	interpolatedHeaders := make(map[string]string, len(step.Headers))
	for k, v := range step.Headers {
		resolved, err := resolveStringValue(v, pCtx)
		if err != nil {
			return fmt.Errorf("http.request: header %q interpolation failed: %w", k, err)
		}
		interpolatedHeaders[k] = resolved
	}

	interpolatedQuery := make(map[string]string, len(step.QueryParams))
	for k, v := range step.QueryParams {
		resolved, err := resolveStringValue(v, pCtx)
		if err != nil {
			return fmt.Errorf("http.request: query param %q interpolation failed: %w", k, err)
		}
		interpolatedQuery[k] = resolved
	}

	interpolatedBody := make(map[string]string, len(step.Body))
	for k, v := range step.Body {
		resolved, err := resolveStringValue(v, pCtx)
		if err != nil {
			return fmt.Errorf("http.request: body key %q interpolation failed: %w", k, err)
		}
		interpolatedBody[k] = resolved
	}

	parsedURL, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("http.request: invalid url %q: %w", rawURL, err)
	}
	if parsedURL.Scheme != "http" && parsedURL.Scheme != "https" {
		return fmt.Errorf("http.request: url must use http or https")
	}
	if len(interpolatedQuery) > 0 {
		q := parsedURL.Query()
		for k, v := range interpolatedQuery {
			q.Set(k, v)
		}
		parsedURL.RawQuery = q.Encode()
	}
	finalURL := parsedURL.String()

	// Build the body once: every retry sends the identical bytes. The
	// helper also sets Content-Type on interpolatedHeaders when needed.
	payload, _, err := httpRequestBody(method, step, interpolatedHeaders, interpolatedBody, pCtx)
	if err != nil {
		return err
	}

	inSettlement := deps != nil && deps.Settlement != nil

	attemptTimeout, err := httpSeconds(step.Timeout, "timeout", pCtx)
	if err != nil {
		return fmt.Errorf("http.request: %w", err)
	}
	if attemptTimeout <= 0 {
		attemptTimeout = defaultHTTPAttemptTimeout
		if inSettlement {
			attemptTimeout = settlementHTTPAttemptTimeout
		}
	}
	retries, err := httpCount(step.Retries, "retries", pCtx)
	if err != nil {
		return fmt.Errorf("http.request: %w", err)
	}
	if retries < 0 {
		retries = 0
		if inSettlement {
			retries = settlementHTTPRetries
		}
	}
	if retries > maxHTTPRetries {
		retries = maxHTTPRetries
	}
	backoff, err := httpSeconds(step.RetryDelay, "retry_delay", pCtx)
	if err != nil {
		return fmt.Errorf("http.request: %w", err)
	}
	if backoff <= 0 {
		if inSettlement {
			backoff = settlementRetryDelay
		} else {
			backoff = defaultHTTPRetryDelay
		}
	}
	maxBody := int64(maxHTTPResponseBody)
	if inSettlement {
		maxBody = settlementMaxResponseBody
	}

	stepLabel := step.Assign
	if stepLabel == "" {
		stepLabel = "(no assign)"
	}

	// Resolve the idempotency key: an explicit step key wins; inside a
	// settlement one is minted once per logical step, recorded before the
	// call, and reused by later attempts/takeovers. A recorded answer for
	// the same request is replayed without touching the network.
	idemKey := ""
	if step.IdempotencyKey != "" {
		idemKey, err = resolveStringValue(step.IdempotencyKey, pCtx)
		if err != nil {
			return fmt.Errorf("http.request: idempotency_key: %w", err)
		}
	}
	replayed := false
	if inSettlement {
		name := settlementCallName(deps, step)
		fingerprint := method + " " + finalURL + " " + string(payload)
		storedKey, recorded, prepErr := deps.Settlement.PrepareHTTP(ctx, name, fingerprint)
		if prepErr != nil {
			return fmt.Errorf("http.request: %w", prepErr)
		}
		if idemKey == "" {
			idemKey = storedKey
		}
		if recorded != nil {
			var result map[string]any
			if json.Unmarshal(recorded, &result) == nil {
				if step.Assign != "" {
					pCtx.Set(step.Assign, result)
				}
				replayed = true
			}
		}
	}
	if idemKey != "" {
		interpolatedHeaders["Idempotency-Key"] = idemKey
	} else if method != http.MethodGet && method != http.MethodHead {
		// Repeat a non-GET only with a key: an unkeyed retry after a timeout
		// could submit the same payment twice.
		retries = 0
	}
	if replayed {
		return nil
	}

	var lastErr error
	for attempt := 0; attempt <= retries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
			}
			backoff *= 2
		}
		if err := ctx.Err(); err != nil {
			// Client disconnected or the settlement deadline elapsed.
			return err
		}

		status, respHeaders, body, attemptErr := doHTTPAttempt(ctx, method, finalURL, payload, interpolatedHeaders, attemptTimeout, maxBody, step.URL)
		if attemptErr != nil {
			// A timeout or reset may have reached the gateway. With a key a
			// repeat is safe; without one the loop runs at most once.
			lastErr = fmt.Errorf("http.request step failed: %s: %w", stepLabel, attemptErr)
			continue
		}
		if status >= 500 || status == http.StatusTooManyRequests {
			lastErr = fmt.Errorf("http.request step failed: %s: upstream answered %d", stepLabel, status)
			continue
		}

		stored := storeHTTPResult(pCtx, step, body, respHeaders, status)
		if inSettlement && stored != nil {
			// Persist the answer before the attempt can be taken over, so a
			// recovery replays it instead of calling the gateway again.
			if recErr := deps.Settlement.RecordHTTP(ctx, settlementCallName(deps, step), stored); recErr != nil {
				return recErr
			}
		}
		return nil
	}
	if lastErr == nil {
		lastErr = errors.New("http.request: no attempt made")
	}
	return lastErr
}

// httpSeconds resolves a whole-seconds field; -1 means unset (the caller
// applies its default).
func httpSeconds(v any, name string, pCtx *PipelineContext) (time.Duration, error) {
	n, err := resolveCount(v, name, pCtx)
	if err != nil {
		return 0, err
	}
	if n < 0 {
		return -1, nil
	}
	if n > 3600 {
		return 0, fmt.Errorf("%s must be at most 3600 seconds", name)
	}
	return time.Duration(n) * time.Second, nil
}

// httpCount resolves a whole-number field; -1 means unset.
func httpCount(v any, name string, pCtx *PipelineContext) (int, error) {
	return resolveCount(v, name, pCtx)
}

// httpRequestBody builds the request body and its content type once.
func httpRequestBody(method string, step *tenant.FunctionStep, headers map[string]string, body map[string]string, pCtx *PipelineContext) ([]byte, string, error) {
	hasRawBody := strings.TrimSpace(step.BodyRaw) != ""
	needsBody := method != http.MethodGet && method != http.MethodHead && (len(body) > 0 || hasRawBody)
	if !needsBody {
		return nil, "", nil
	}
	contentType := findHeaderValue(headers, "content-type")
	switch {
	case hasRawBody:
		raw, err := resolveStringValue(step.BodyRaw, pCtx)
		if err != nil {
			return nil, "", fmt.Errorf("http.request: body_raw interpolation failed: %w", err)
		}
		if contentType == "" {
			headers["Content-Type"] = "application/json"
		}
		return []byte(raw), contentType, nil
	case strings.Contains(strings.ToLower(contentType), "application/x-www-form-urlencoded"):
		form := url.Values{}
		for k, v := range body {
			form.Set(k, v)
		}
		return []byte(form.Encode()), contentType, nil
	default:
		jsonBody := make(map[string]any, len(body))
		for k, v := range body {
			jsonBody[k] = v
		}
		payload, err := json.Marshal(jsonBody)
		if err != nil {
			return nil, "", fmt.Errorf("http.request: failed to marshal body: %w", err)
		}
		if contentType == "" {
			headers["Content-Type"] = "application/json"
		}
		return payload, contentType, nil
	}
}

// doHTTPAttempt makes one HTTP call. The attempt's own timeout bounds it and
// the caller's context (client disconnect, settlement deadline) cancels it
// immediately. The response body is always drained/closed so a failed attempt
// releases its connection back to the pool (or closes the socket).
func doHTTPAttempt(ctx context.Context, method, finalURL string, payload []byte, headers map[string]string, timeout time.Duration, maxBody int64, clientURL string) (int, http.Header, []byte, error) {
	attemptCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var bodyReader io.Reader
	if payload != nil {
		bodyReader = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(attemptCtx, method, finalURL, bodyReader)
	if err != nil {
		return 0, nil, nil, fmt.Errorf("failed to create request: %w", err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := ClientFor(ctx, clientURL).Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer func() {
		// Drain a little so the connection can be reused, then close: an
		// attempt that ends in failure must not pin a socket.
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil {
		return 0, nil, nil, fmt.Errorf("reading response: %w", err)
	}
	if int64(len(data)) > maxBody {
		return 0, nil, nil, fmt.Errorf("response body exceeds the %d-byte limit", maxBody)
	}
	return resp.StatusCode, resp.Header, data, nil
}

// storeHTTPResult assigns the response the way http.request always has: a
// JSON object as itself plus __status; anything else is wrapped under __body.
// It returns the stored map (nil when the step has no assign), which a
// settlement also records for a takeover to replay.
func storeHTTPResult(pCtx *PipelineContext, step *tenant.FunctionStep, data []byte, headers http.Header, status int) map[string]any {
	if step.Assign == "" {
		return nil
	}
	var result any
	if len(data) > 0 {
		if strings.Contains(headers.Get("Content-Type"), "application/json") {
			if err := json.Unmarshal(data, &result); err != nil {
				result = string(data)
			}
		} else {
			result = string(data)
		}
	}
	var stored map[string]any
	switch v := result.(type) {
	case map[string]any:
		// JSON object — merge __status directly.
		v["__status"] = status
		stored = v
	default:
		// Array, scalar, string, or nil — wrap in a container.
		stored = map[string]any{"__status": status}
		if result != nil {
			stored["__body"] = result
		}
	}
	pCtx.Set(step.Assign, stored)
	return stored
}

// resolveStringValue resolves a potentially-templated string to a plain string.
// Uses ResolveString and coerces the result to string.
func resolveStringValue(s string, pCtx *PipelineContext) (string, error) {
	if s == "" {
		return "", nil
	}
	resolved, err := ResolveString(s, pCtx)
	if err != nil {
		return "", err
	}
	if resolved == nil {
		return "", nil
	}
	switch v := resolved.(type) {
	case string:
		return v, nil
	default:
		return fmt.Sprintf("%v", v), nil
	}
}

// findHeaderValue looks up a header value case-insensitively.
func findHeaderValue(headers map[string]string, lowerKey string) string {
	for k, v := range headers {
		if strings.ToLower(k) == lowerKey {
			return v
		}
	}
	return ""
}
