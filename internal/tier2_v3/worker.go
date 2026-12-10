// Package tier2_v3 — worker.go
// Manages a singleton Rod browser process and a bounded pool of reusable tabs.
// go-rod replaces chromedp entirely. The classifier logic, the 4s window and
// the early-exit threshold are preserved exactly; this file only makes candidate
// selection deterministic and makes tab return/lifecycle exception-safe.
package tier2_v3

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/careerscout/careerscout/internal/capture"
	"github.com/go-rod/rod"
	"github.com/go-rod/rod/lib/launcher"
	"github.com/go-rod/rod/lib/proto"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
)

const (
	// hitWaitTimeout is the fixed window we wait for job API XHR/Fetch calls.
	// Real XHRs fire within 1–3s of navigation; the window is unchanged from
	// the original implementation so timing budgets stay comparable.
	hitWaitTimeout = 4 * time.Second

	// earlyExitConfidence triggers immediate tab release and result return as
	// soon as a scored candidate reaches it.
	earlyExitConfidence = 0.85

	// tabAcquireTimeout bounds how long a probe waits for a free pooled tab.
	tabAcquireTimeout = 60 * time.Second

	// processTimeout bounds all page-scoped work for one probe.
	processTimeout = 20 * time.Second

	// interceptResetTimeout bounds the defensive Fetch.disable that clears any
	// residual interception state before a tab is returned to the pool.
	interceptResetTimeout = 2 * time.Second

	// blankResetTimeout bounds the best-effort about:blank reset. It is only
	// a convenience: the next probe's Navigate calls StopLoading and replaces
	// the document, so a slow/failed blank reset must not discard a healthy tab.
	blankResetTimeout = 750 * time.Millisecond

	// earlySettleTimeout bounds how long the early-exit path waits for requests
	// that were already observed before the trigger to finish scoring.
	earlySettleTimeout = 200 * time.Millisecond

	// windowSettleTimeout bounds the boundary drain on window-end and
	// navigation-failure paths: requests already observed and still loading
	// their response get this long to finish scoring before the snapshot. The
	// cap matches the P95 budget slack over the fixed 4s window (4.0s + 0.5s);
	// when no request is in flight the wait returns immediately.
	windowSettleTimeout = 500 * time.Millisecond
)

// terminalKind names how a probe's observation window ended. Every terminal
// kind feeds the same candidate snapshot into finishProbe.
type terminalKind string

const (
	terminalEarly   terminalKind = "early"
	terminalWindow  terminalKind = "window"
	terminalNavFail terminalKind = "nav-fail"
	terminalTimeout terminalKind = "timeout"
)

// WorkerPool manages a singleton Rod browser and a bounded pool of reusable tabs.
//
// tabPool is a buffered channel of tab tokens. Its capacity is the pool size and
// it is filled with exactly that many tabs at construction. Every successful
// borrow receives one token and every Process returns exactly one token (the
// same tab after sanitization, or a freshly created replacement when the
// borrowed tab could not be trusted), so len(tabPool) returns to its initial
// value after any number of probes, including failures and timeouts.
type WorkerPool struct {
	classifier *Classifier
	browser    *rod.Browser
	tabPool    chan *rod.Page
	log        *zap.Logger
	capture    *capture.NetworkCapture
	db         *pgxpool.Pool
	runID      string

	closeOnce sync.Once
}

// CDPResult is the output from a single browser-based URL analysis.
type CDPResult struct {
	Domain     string
	RawURL     string
	CompanyID  string
	Success    bool
	APIURL     string
	HTTPMethod string
	Headers    map[string]string
	Body       string
	Confidence float64
	Error      string
}

// NewWorkerPool starts a singleton headless Chrome via Rod and pre-warms the tab pool.
func NewWorkerPool(ctx context.Context, _ int, log *zap.Logger, db *pgxpool.Pool, runID string) *WorkerPool {
	defaultTabs := 6
	if runtime.GOOS == "linux" {
		defaultTabs = 20
	}
	tabCount := envIntPositive("BROWSER_TABS", defaultTabs)

	chromeBin := resolveChromeBin()

	if chromeBin != "" {
		log.Info("initializing rod browser", zap.String("os", runtime.GOOS), zap.String("chrome_bin", chromeBin))
	} else {
		log.Info("initializing rod browser", zap.String("os", runtime.GOOS), zap.String("chrome_bin", "rod-default-download"))
	}

	browser := launchRodBrowser(log, chromeBin)

	nc, err := capture.New()
	if err != nil {
		log.Fatal("failed to initialize network capture", zap.Error(err))
	}

	wp := &WorkerPool{
		classifier: NewClassifier(),
		browser:    browser,
		tabPool:    make(chan *rod.Page, tabCount),
		log:        log,
		capture:    nc,
		db:         db,
		runID:      runID,
	}

	// Pre-warm the tab pool with clean tabs that carry the anti-detection
	// script for every document they load.
	for i := 0; i < tabCount; i++ {
		page, err := wp.newPoolTab()
		if err != nil {
			log.Fatal("failed to pre-warm browser tab", zap.Int("tab_index", i), zap.Error(err))
		}
		wp.tabPool <- page
	}

	log.Info("go-rod browser ready", zap.Int("tab_pool", tabCount))

	return wp
}

// resolveChromeBin picks a usable browser binary: CHROME_BIN/CHROME_PATH env,
// the conventional Linux Chrome path, then rod's platform LookPath (which
// checks the standard Windows/macOS install locations and PATH). An empty
// result lets rod download its pinned Chromium.
func resolveChromeBin() string {
	if bin := os.Getenv("CHROME_BIN"); bin != "" {
		return bin
	}
	if bin := os.Getenv("CHROME_PATH"); bin != "" {
		return bin
	}
	if runtime.GOOS == "linux" {
		if _, err := os.Stat("/usr/bin/google-chrome"); err == nil {
			return "/usr/bin/google-chrome"
		}
	}
	if found, ok := launcher.LookPath(); ok {
		return found
	}
	return ""
}

// newRodLauncher builds the headless rod launcher with the same hardened flags
// as the original pool. An empty chromeBin lets rod resolve (and if needed
// download) its pinned Chromium.
func newRodLauncher(chromeBin string) *launcher.Launcher {
	l := launcher.New().
		Headless(true).
		NoSandbox(true).
		Set("disable-gpu", "").
		Set("disable-dev-shm-usage", "").
		Set("disable-extensions", "").
		Set("disable-background-networking", "").
		Set("disable-default-apps", "").
		Set("disable-sync", "").
		Set("blink-settings", "imagesEnabled=false")
	if chromeBin != "" {
		l = l.Bin(chromeBin)
	}
	return l
}

// launchRodBrowser starts the browser. If the resolved binary cannot be driven
// by rod (e.g. a too-new system Chrome that refuses the debug endpoint), the
// launcher is retried once without an explicit binary so rod uses its pinned
// Chromium. Startup failure is fatal, matching the original MustLaunch behavior.
func launchRodBrowser(log *zap.Logger, chromeBin string) *rod.Browser {
	u, err := newRodLauncher(chromeBin).Launch()
	if err == nil {
		return rod.New().ControlURL(u).MustConnect()
	}

	log.Warn("primary browser launch failed; retrying with rod-managed Chromium",
		zap.String("chrome_bin", chromeBin), zap.Error(err))

	u, err = newRodLauncher("").Launch()
	if err != nil {
		log.Fatal("failed to launch browser (configured binary and rod-managed Chromium both failed)", zap.Error(err))
	}
	return rod.New().ControlURL(u).MustConnect()
}

// AvailableTabs returns the number of tabs currently idle in the pool.
func (wp *WorkerPool) AvailableTabs() int {
	if wp == nil || wp.tabPool == nil {
		return 0
	}
	return len(wp.tabPool)
}

// TabCapacity returns the configured pool size.
func (wp *WorkerPool) TabCapacity() int {
	if wp == nil || wp.tabPool == nil {
		return 0
	}
	return cap(wp.tabPool)
}

func (wp *WorkerPool) recordNearMiss(domain, url, contentType, body string, size int, urlScore, bodyScore, confidence float64) {
	if wp.db == nil {
		return
	}
	_, err := wp.db.Exec(context.Background(), `
		INSERT INTO near_misses (run_id, domain, url, response_content_type, response_body, response_size, url_score, body_score, final_confidence)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
		ON CONFLICT DO NOTHING`,
		wp.runID, domain, url, contentType, body, size, urlScore, bodyScore, confidence,
	)
	if err != nil {
		wp.log.Warn("failed to record near-miss", zap.String("url", url), zap.Error(err))
	}
}

// Close stops capture, closes the pool channel and all idle tabs, then the browser.
func (wp *WorkerPool) Close() {
	if wp.capture != nil {
		_ = wp.capture.Close()
	}
	wp.closeOnce.Do(func() {
		if wp.tabPool != nil {
			close(wp.tabPool)
		}
	})
	for page := range wp.tabPool {
		_ = page.Close()
	}
	_ = wp.browser.Close()
}

// newPoolTab creates a fresh browser tab and installs the anti-detection
// script so it applies to every future navigation on the tab.
func (wp *WorkerPool) newPoolTab() (*rod.Page, error) {
	page, err := wp.browser.Page(proto.TargetCreateTarget{URL: "about:blank"})
	if err != nil {
		return nil, err
	}
	if _, err := (proto.PageAddScriptToEvaluateOnNewDocument{Source: suppressJS}).Call(page); err != nil {
		wp.log.Warn("failed to install anti-detection script on tab", zap.Error(err))
	}
	return page, nil
}

// Process navigates rawURL in a borrowed tab, intercepts XHR/Fetch calls via
// rod HijackRequests, and returns the best job API hit within hitWaitTimeout.
//
// Candidate selection is identical on every terminal path (window elapsed,
// early exit, navigation failure, context timeout): the candidateCollector's
// frozen snapshot applies highest-confidence-wins with earliest-arrival tie
// break. Once an early threshold candidate is selected, later arrivals cannot
// change the result and the selected candidate is never dropped.
//
// The borrowed tab is always returned to the pool exactly once (sanitized and
// reused, or closed and replaced when its state is untrusted), regardless of
// how the probe ends or whether a panic occurs.
func (wp *WorkerPool) Process(ctx context.Context, rawURL, domain, companyID string) (out CDPResult) {
	base := CDPResult{Domain: domain, RawURL: rawURL, CompanyID: companyID}
	out = base

	wp.log.Debug("waiting for browser tab", zap.String("domain", domain))
	waitStart := time.Now()

	// Borrow a tab from the pool — blocks if all tabs are busy (backpressure).
	// A separate bounded timeout covers tab acquisition.
	acquireCtx, acquireCancel := context.WithTimeout(ctx, tabAcquireTimeout)
	defer acquireCancel()

	var poolPage *rod.Page
	select {
	case <-acquireCtx.Done():
		out.Error = tabAcquireErrorMessage(ctx, acquireCtx.Err())
		return out
	case poolPage = <-wp.tabPool:
		wp.log.Debug("acquired browser tab",
			zap.String("domain", domain),
			zap.Duration("wait_time", time.Since(waitStart).Round(time.Millisecond)))
	}

	// Single lifecycle guarantee: recover unexpected panics into a failed
	// result and ALWAYS return the tab (as a sanitized token or a replacement)
	// to the pool before Process returns.
	defer func() {
		if r := recover(); r != nil {
			wp.log.Error("panic recovered in probe",
				zap.String("domain", domain),
				zap.Any("panic", r),
				zap.Stack("probe-panic"))
			out = CDPResult{
				Domain:    domain,
				RawURL:    rawURL,
				CompanyID: companyID,
				Error:     fmt.Sprintf("panic: %v", r),
			}
		}
		wp.releaseTab(poolPage)
	}()

	// Bound all page work for this probe.
	processCtx, processCancel := context.WithTimeout(ctx, processTimeout)
	defer processCancel()

	// The hijack router runs on a context rooted at Background (not the probe
	// context) so that router.Stop()'s Fetch.disable CDP call still succeeds
	// after the probe's deadline or the caller's context has expired.
	sessionCtx, sessionCancel := context.WithCancel(context.Background())
	defer sessionCancel()

	collector := newCandidateCollector(earlyExitConfidence)

	// Per-probe context copies share the same underlying tab/session; the
	// pooled pointer itself keeps its long-lived browser context.
	procPage := poolPage.Context(processCtx)
	routerPage := poolPage.Context(sessionCtx)

	router := routerPage.HijackRequests()
	var routerStopOnce sync.Once
	stopRouter := func() {
		routerStopOnce.Do(func() {
			if err := router.Stop(); err != nil {
				wp.log.Debug("router stop failed", zap.String("domain", domain), zap.Error(err))
			}
		})
	}
	defer stopRouter()

	// Single catch-all hijack handler. Resource-type and URL blocking are done
	// inside the handler to work with rod's 2-arg Add API; only XHR/Fetch
	// requests reach the scorer/collector. The gate decisions are the original
	// ones and must not be relaxed.
	err := router.Add("*", "", func(h *rod.Hijack) {
		// A failure inside a rod dispatch goroutine must never kill the process
		// or leave the probe without its cleanup; the per-event goroutine is
		// independent of Process's recover, so guard it here.
		defer func() { _ = recover() }()

		reqType := string(h.Request.Type())
		reqURL := h.Request.URL().String()

		// Block non-API resource types at the network layer.
		for _, t := range blockedResourceTypes {
			if reqType == t {
				_ = h.Response.Fail(proto.NetworkErrorReasonAborted)
				return
			}
		}

		// Block analytics/tracking URLs.
		if ShouldBlockURL(reqURL) {
			_ = h.Response.Fail(proto.NetworkErrorReasonAborted)
			return
		}

		// Only score XHR and Fetch — continue all other types without scoring.
		if reqType != "XHR" && reqType != "Fetch" {
			h.ContinueRequest(&proto.FetchContinueRequest{})
			return
		}

		wp.dispatchHijack(sessionCtx, h, domain, collector)
	})
	if err != nil {
		out.Error = fmt.Sprintf("hijack setup failed: %v", err)
		return out
	}

	go router.Run()

	// Navigation is non-blocking; the terminal decision is driven by the
	// window timer / early signal / nav result / context deadline.
	navErrCh := make(chan error, 1)
	go func() {
		navErrCh <- procPage.Navigate(rawURL)
	}()

	windowTimer := time.NewTimer(hitWaitTimeout)
	defer windowTimer.Stop()

	terminal := terminalWindow
	var navErr error
loop:
	for {
		select {
		case <-collector.earlyChan():
			terminal = terminalEarly
			break loop

		case <-windowTimer.C:
			terminal = terminalWindow
			break loop

		case navErr = <-navErrCh:
			if navErr == nil {
				// Navigation command was accepted; keep listening for the window.
				continue
			}
			terminal = terminalNavFail
			break loop

		case <-processCtx.Done():
			terminal = terminalTimeout
			break loop

		case <-ctx.Done():
			terminal = terminalTimeout
			break loop
		}
	}

	// Path-specific boundary settling. All paths then freeze the collector and
	// take the same snapshot, so selection semantics are identical.
	switch terminal {
	case terminalEarly:
		_ = procPage.StopLoading()
		// Let requests already observed before the trigger finish scoring within
		// a tight bound; the trigger candidate is already safely recorded.
		if seq, ok := collector.triggerSeq(); ok {
			collector.waitForOlder(seq, earlySettleTimeout)
		}
		collector.freeze()

	case terminalWindow, terminalNavFail:
		// Stop admitting new arrivals, then give already-arrived responses a
		// bounded chance to finish so a high-score request racing the boundary
		// is not reported as "no job API".
		collector.markDraining()
		collector.waitInflight(windowSettleTimeout)
		collector.freeze()

	case terminalTimeout:
		// The budget is already spent; take whatever was recorded.
		collector.freeze()
	}

	// Tear down interception deterministically BEFORE the tab is sanitized and
	// returned, so no router/Fetch state survives into the next probe.
	stopRouter()

	hit := collector.snapshot()
	out = finishProbe(base, terminal, hit, navErr)

	if out.Success {
		wp.log.Info("discovered",
			zap.String("domain", domain),
			zap.String("terminal", string(terminal)),
			zap.String("url", out.APIURL),
			zap.Float64("conf", out.Confidence),
			zap.Duration("elapsed", time.Since(waitStart).Round(time.Millisecond)),
		)
	} else {
		wp.log.Info("probe finished without job candidate",
			zap.String("domain", domain),
			zap.String("terminal", string(terminal)),
			zap.String("error", out.Error),
			zap.Duration("elapsed", time.Since(waitStart).Round(time.Millisecond)),
		)
	}
	return out
}

// tabAcquireErrorMessage reports why tab acquisition failed.
func tabAcquireErrorMessage(parentCtx context.Context, acquireErr error) string {
	if parentCtx.Err() != nil {
		return "processing cancelled while waiting for browser tab"
	}
	if acquireErr != nil {
		return fmt.Sprintf("timeout waiting for browser tab (>%s)", tabAcquireTimeout)
	}
	return "timeout waiting for browser tab"
}

// finishProbe maps a terminal path plus the single selected candidate onto the
// result. Every terminal path shares this implementation: a candidate that
// exists is always returned (even on early exit, navigation failure or
// timeout), and with no candidate each path reports its own failure reason.
func finishProbe(base CDPResult, terminal terminalKind, hit *NetworkHit, navErr error) CDPResult {
	if hit != nil {
		base.Success = true
		base.APIURL = hit.URL
		base.HTTPMethod = hit.Method
		base.Headers = hit.Headers
		base.Body = hit.PostData
		base.Confidence = hit.Confidence
		return base
	}

	switch terminal {
	case terminalEarly:
		base.Error = "early-exit threshold reached but no candidate was selected"
	case terminalNavFail:
		if navErr != nil {
			base.Error = fmt.Sprintf("nav error: %v", navErr)
		} else {
			base.Error = "navigation failed, no job API detected"
		}
	case terminalTimeout:
		base.Error = "process timeout, no job API detected"
	default:
		base.Error = "no job API detected"
	}
	return base
}

// releaseTab returns a borrowed tab to the pool after clearing residual
// interception state. The probe's own router.Stop() already disabled Fetch and
// cancelled its event loop; the defensive Fetch.disable here guarantees no
// interception patterns survive even if that call failed. If the CDP session
// itself is unusable, the tab is closed and a fresh replacement is returned so
// pool capacity is preserved. The best-effort about:blank reset never causes
// a healthy tab to be discarded and never blocks the return for long.
//
// This never blocks indefinitely and never panics.
func (wp *WorkerPool) releaseTab(poolPage *rod.Page) {
	if poolPage == nil {
		return
	}

	resetCtx, resetCancel := context.WithTimeout(context.Background(), interceptResetTimeout)
	defer resetCancel()
	if err := (proto.FetchDisable{}).Call(poolPage.Context(resetCtx)); err != nil {
		wp.log.Warn("Fetch disable on release failed; discarding and replacing tab", zap.Error(err))
		wp.replaceTab(poolPage)
		return
	}

	// Best-effort page-state reset with a tight budget. The next probe starts
	// by navigating to its target (rod Navigate calls StopLoading first), so a
	// slow blank reset cannot affect the next probe's interception or scoring.
	blankCtx, blankCancel := context.WithTimeout(context.Background(), blankResetTimeout)
	defer blankCancel()
	if _, err := (proto.PageNavigate{URL: "about:blank"}).Call(poolPage.Context(blankCtx)); err != nil {
		wp.log.Debug("best-effort about:blank reset skipped", zap.Error(err))
	}

	wp.sendTabBack(poolPage)
}

// replaceTab closes an untrusted tab and returns a freshly created replacement
// to the pool. If replacement creation fails the pool temporarily runs below
// capacity rather than handing out a broken tab.
func (wp *WorkerPool) replaceTab(old *rod.Page) {
	_ = old.Close()
	fresh, err := wp.newPoolTab()
	if err != nil || fresh == nil {
		wp.log.Error("failed to create replacement tab; pool capacity temporarily reduced", zap.Error(err))
		return
	}
	wp.sendTabBack(fresh)
}

// sendTabBack returns a tab token to the channel. The borrow/return invariant
// guarantees a free slot for the borrowed token; the recover guards against a
// send on a closed pool during shutdown.
func (wp *WorkerPool) sendTabBack(page *rod.Page) {
	defer func() {
		if r := recover(); r != nil {
			_ = page.Close()
		}
	}()
	wp.tabPool <- page
}

// dispatchHijack contains the per-request interception decision: resource/URL
// blocking is handled by the caller closure; this scores XHR/Fetch requests and
// offers qualifying candidates to the probe collector. The scoring and
// blocking judgments are unchanged from the original implementation.
func (wp *WorkerPool) dispatchHijack(reqCtx context.Context, h *rod.Hijack, domain string, c *candidateCollector) {
	reqURL := h.Request.URL().String()

	// URL-based blocking for analytics even for XHR/Fetch.
	if ShouldBlockURL(reqURL) {
		h.ContinueRequest(&proto.FetchContinueRequest{})
		return
	}

	// Reserve the arrival slot before fetching the response, so simultaneous
	// requests are ordered by observation time rather than response-load time.
	seq, ok := c.begin()
	if !ok {
		// The probe has already settled (early freeze / window end / timeout);
		// do not score this request and do not let it influence the result.
		h.ContinueRequest(&proto.FetchContinueRequest{})
		return
	}
	defer c.end(seq)

	// Tie the duplicate response fetch to the probe session so stopping the
	// router aborts any still-running fetch instead of letting it outlive the
	// probe and race the next borrow of this tab.
	h.Request.SetContext(reqCtx)

	rawHeaders := h.Request.Headers()
	headers := make(map[string]string, len(rawHeaders))
	for k, v := range rawHeaders {
		headers[k] = fmt.Sprint(v)
	}

	reqBody := h.Request.Body()

	// Transparently load the response to access the body for Stage 2 scoring
	// and response headers/size for Path A.
	err := h.LoadResponse(http.DefaultClient, true)
	if err != nil {
		return // Network error fetching resource; abort processing this request
	}

	respBodyStr := h.Response.Body()
	respBodyBytes := []byte(respBodyStr)
	respSize := len(respBodyBytes)

	// Extract Content-Type for Path A.
	var respContentType string
	respHeadersPayload := h.Response.Payload().ResponseHeaders
	for _, hdr := range respHeadersPayload {
		if strings.ToLower(hdr.Name) == "content-type" {
			respContentType = hdr.Value
			break
		}
	}

	// Block HTML responses — job APIs always return JSON, never HTML.
	if ShouldBlockContentType(respContentType) {
		return
	}

	// Early exit: if the URL is on the response blocklist, skip scoring entirely.
	// This prevents cookielaw.org, statuspage.io, etc. from ever reaching the database.
	if isBlockedResponseURL(reqURL) {
		return
	}

	// Calculate independent path scores.
	urlConf := ScoreURLPath(reqURL, h.Request.Method(), respContentType, respSize)
	bodyConf, _ := wp.classifier.ScoreResponseBody(reqURL, respBodyBytes)

	// Calculate final combination using classifier logic.
	conf := wp.classifier.CalculateFinalConfidence(urlConf, bodyConf, reqURL)

	minConfStr := os.Getenv("MIN_CONFIDENCE")
	minConf := 0.60
	if minConfStr != "" {
		if val, err := strconv.ParseFloat(minConfStr, 64); err == nil {
			minConf = val
		}
	}

	// Always record to the capture file for post-scan analytics.
	entry := capture.CaptureEntry{
		Timestamp:       time.Now(),
		Domain:          domain,
		URL:             reqURL,
		Method:          h.Request.Method(),
		RequestHeaders:  headers,
		ResponseStatus:  h.Response.Payload().ResponseCode,
		ClassifierScore: urlConf,
		BodyScore:       bodyConf,
		WasHit:          conf >= minConf,
	}

	// Response headers.
	respHeaders := h.Response.Payload().ResponseHeaders
	if respHeaders != nil {
		rh := make(map[string]string)
		for _, h := range respHeaders {
			rh[h.Name] = h.Value
		}
		entry.ResponseHeaders = rh
	}

	// Preview body.
	if len(respBodyBytes) > 2048 {
		entry.ResponseBodyPreview = string(respBodyBytes[:2048])
	} else {
		entry.ResponseBodyPreview = respBodyStr
	}

	// WasHit is based on the blended confidence vs MIN_CONFIDENCE threshold.
	finalHit := conf >= minConf
	entry.WasHit = finalHit

	if conf < minConf && (urlConf >= 0.35 || bodyConf >= 0.35) {
		// Store near-miss for later review.
		go wp.recordNearMiss(domain, reqURL, respContentType, respBodyStr, respSize, urlConf, bodyConf, conf)
	}

	if wp.capture != nil {
		_ = wp.capture.Record(entry)
	}

	// If it doesn't meet the MIN_CONFIDENCE threshold, stop processing.
	if !finalHit {
		return
	}

	hit := &NetworkHit{
		URL:        reqURL,
		Method:     h.Request.Method(),
		Headers:    headers,
		PostData:   reqBody,
		Confidence: conf,
		Seq:        seq,
	}

	wp.log.Info("interceptor: candidate",
		zap.String("domain", domain),
		zap.String("url", reqURL),
		zap.Float64("url_conf", urlConf),
		zap.Float64("body_conf", bodyConf),
		zap.Float64("conf", conf),
		zap.Int64("seq", seq),
	)

	// The collector applies the deterministic selection rule and fires the
	// early-exit signal exactly once when this candidate crosses the threshold.
	c.offer(hit)
}

// pickBest drains hitCh and returns the candidate with the highest confidence.
// On an exact tie the first candidate received from the channel wins (channel
// delivery is FIFO), which matches the arrival-order tie-break. Kept for
// backward compatibility with internal callers/tests; Process now uses
// candidateCollector as its single selection source.
func pickBest(hitCh chan *NetworkHit) *NetworkHit {
	var best *NetworkHit
	for {
		select {
		case h := <-hitCh:
			if best == nil || h.Confidence > best.Confidence {
				best = h
			}
		default:
			return best
		}
	}
}

// suppressJS hides navigator.webdriver before any page script runs. It is also
// installed per tab via Page.addScriptToEvaluateOnNewDocument so it survives
// navigations.
const suppressJS = `
Object.defineProperty(navigator, 'webdriver', { get: () => undefined, configurable: true });
window.chrome = { runtime: {} };
`

// envIntPositive reads a positive int env var, returns def if missing/invalid/non-positive.
func envIntPositive(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return def
	}
	return n
}
