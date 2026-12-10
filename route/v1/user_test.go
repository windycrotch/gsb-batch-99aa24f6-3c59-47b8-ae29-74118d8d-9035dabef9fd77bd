package v1

import (
	json2 "encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/IceWhaleTech/CasaOS-Common/utils/jwt"
	"github.com/IceWhaleTech/CasaOS-Common/utils/logger"
	"github.com/IceWhaleTech/CasaOS-UserService/model"
	"github.com/IceWhaleTech/CasaOS-UserService/pkg/config"
	"github.com/IceWhaleTech/CasaOS-UserService/service"
	model2 "github.com/IceWhaleTech/CasaOS-UserService/service/model"
	"github.com/glebarez/sqlite"
	"github.com/labstack/echo/v4"
	"gorm.io/gorm"
)

func TestMain(m *testing.M) {
	logger.LogInitConsoleOnly()
	os.Exit(m.Run())
}

// stubGateway is a stand-in for the CasaOS gateway management service, which
// NewService pings on startup.
func stubGateway(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	return srv
}

// setupTestEnv builds a fresh service instance backed by a temp sqlite DB,
// mimicking a freshly booted (or restarted) user service. It returns the
// base dir so tests can inspect the user data path and the DB path.
func setupTestEnv(t *testing.T) (baseDir string, dbPath string) {
	t.Helper()

	baseDir = t.TempDir()

	runtimeDir := filepath.Join(baseDir, "runtime")
	if err := os.MkdirAll(runtimeDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// NewManagementService requires this file to exist and be pingable
	if err := os.WriteFile(filepath.Join(runtimeDir, "management.url"), []byte(stubGateway(t).URL), 0o600); err != nil {
		t.Fatal(err)
	}

	dbPath = filepath.Join(baseDir, "db")
	openServiceOnDB(t, dbPath, runtimeDir, filepath.Join(baseDir, "userdata"))

	// reset rate limiter and registration keys between tests
	loginLimiter = newSourceRateLimiter(5, time.Minute)
	service.UserRegisterKeys = service.NewRegisterKeyStore()

	return baseDir, dbPath
}

func openServiceOnDB(t *testing.T, dbPath, runtimeDir, userDataPath string) {
	t.Helper()

	if err := os.MkdirAll(dbPath, 0o755); err != nil {
		t.Fatal(err)
	}

	db, err := gorm.Open(sqlite.Open(filepath.Join(dbPath, "user.db")), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	// close the handle so the temp dir can be cleaned up on Windows
	t.Cleanup(func() {
		if sqlDB, err := db.DB(); err == nil {
			sqlDB.Close()
		}
	})

	// mirror the production pool settings from pkg/sqlite
	if sqlDB, err := db.DB(); err == nil {
		sqlDB.SetMaxIdleConns(10)
		sqlDB.SetMaxOpenConns(1)
	}
	if err := db.AutoMigrate(model2.UserDBModel{}, model.EventModel{}); err != nil {
		t.Fatal(err)
	}

	config.AppInfo.UserDataPath = userDataPath
	service.MyService = service.NewService(db, runtimeDir)
}

func newTestRouter() *echo.Echo {
	e := echo.New()
	e.POST("/v1/users/register", PostUserRegister)
	e.POST("/v1/users/login", PostUserLogin)
	e.POST("/v1/users/refresh", PostUserRefreshToken)
	e.GET("/v1/users/status", GetUserStatus)
	return e
}

func doJSON(t *testing.T, e *echo.Echo, method, path string, body map[string]string, headers map[string]string) (*httptest.ResponseRecorder, model.Result) {
	t.Helper()

	var reader *strings.Reader
	if body != nil {
		b, err := json2.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = strings.NewReader(string(b))
	} else {
		reader = strings.NewReader("")
	}

	req := httptest.NewRequest(method, path, reader)
	req.Header.Set(echo.HeaderContentType, echo.MIMEApplicationJSON)
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	rec := httptest.NewRecorder()
	e.ServeHTTP(rec, req)

	result := model.Result{}
	_ = json2.Unmarshal(rec.Body.Bytes(), &result)

	return rec, result
}

func getStatus(t *testing.T, e *echo.Echo) (bool, string) {
	t.Helper()
	_, result := doJSON(t, e, http.MethodGet, "/v1/users/status", nil, nil)
	data, ok := result.Data.(map[string]interface{})
	if !ok {
		t.Fatalf("unexpected status response: %+v", result)
	}
	initialized, _ := data["initialized"].(bool)
	key, _ := data["key"].(string)
	return initialized, key
}

func register(t *testing.T, e *echo.Echo, username, password, key string) model.Result {
	t.Helper()
	_, result := doJSON(t, e, http.MethodPost, "/v1/users/register", map[string]string{
		"username": username,
		"password": password,
		"key":      key,
	}, nil)
	return result
}

func login(t *testing.T, e *echo.Echo, username, password, sourceIP string) (int, model.Result) {
	t.Helper()
	headers := map[string]string{}
	if sourceIP != "" {
		headers["X-Forwarded-For"] = sourceIP
	}
	rec, result := doJSON(t, e, http.MethodPost, "/v1/users/login", map[string]string{
		"username": username,
		"password": password,
	}, headers)
	return rec.Code, result
}

// TestParallelBootstrap verifies that multiple devices can fetch status in
// parallel, each receives a working one-time key, and once the first user
// exists the status flips to initialized and no new keys are issued.
func TestParallelBootstrap(t *testing.T) {
	setupTestEnv(t)
	e := newTestRouter()

	// multiple devices open the wizard concurrently
	const devices = 5
	keys := make([]string, devices)
	var wg sync.WaitGroup
	for i := 0; i < devices; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			initialized, key := getStatus(t, e)
			if initialized {
				t.Errorf("expected uninitialized on fresh service")
			}
			if key == "" {
				t.Errorf("expected a registration key")
			}
			keys[i] = key
		}(i)
	}
	wg.Wait()

	// every key is distinct and independently usable exactly once
	seen := map[string]bool{}
	for i, key := range keys {
		if seen[key] {
			t.Fatalf("duplicate key issued: %s", key)
		}
		seen[key] = true

		result := register(t, e, fmt.Sprintf("user%d", i), "password123", key)
		if result.Success != 200 {
			t.Fatalf("registration with issued key %d failed: %+v", i, result)
		}

		// same key cannot be used twice
		again := register(t, e, fmt.Sprintf("other%d", i), "password123", key)
		if again.Success == 200 {
			t.Fatalf("key %d was accepted twice", i)
		}
	}

	// after the first user exists, status must report initialized and no key
	initialized, key := getStatus(t, e)
	if !initialized {
		t.Fatal("expected initialized=true after first user")
	}
	if key != "" {
		t.Fatalf("expected no new key after initialization, got %q", key)
	}

	// user data directories must exist for every registered user
	for i := 0; i < devices; i++ {
		user := service.MyService.User().GetUserInfoByUserName(fmt.Sprintf("user%d", i))
		if user.Id == 0 {
			t.Fatalf("user%d missing", i)
		}
		dir := config.AppInfo.UserDataPath + "/" + fmt.Sprint(user.Id)
		if st, err := os.Stat(dir); err != nil || !st.IsDir() {
			t.Fatalf("user data dir missing for user%d: %s", i, dir)
		}
	}
}

// TestConcurrentRegistrationSameKey hammers one key with 50 concurrent
// registrations: exactly one may succeed and the user table must end up
// with exactly one record.
func TestConcurrentRegistrationSameKey(t *testing.T) {
	setupTestEnv(t)
	e := newTestRouter()

	_, key := getStatus(t, e)
	if key == "" {
		t.Fatal("expected a registration key")
	}

	const n = 50
	results := make([]model.Result, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i] = register(t, e, fmt.Sprintf("contender%d", i), "password123", key)
		}(i)
	}
	wg.Wait()

	successes := 0
	for i, r := range results {
		if r.Success == 200 {
			successes++
		} else if r.Message == "" {
			t.Errorf("request %d failed without a clear error message: %+v", i, r)
		}
	}
	if successes != 1 {
		t.Fatalf("expected exactly 1 successful registration, got %d", successes)
	}
	if count := service.MyService.User().GetUserCount(); count != 1 {
		t.Fatalf("expected exactly 1 user record, got %d", count)
	}
}

// TestLoginRateLimitPerSource verifies per-source limiting: 20 sources x 5
// concurrent logins all succeed, the 6th attempt from one source is 429,
// other sources are unaffected, and P95 stays below 200ms.
func TestLoginRateLimitPerSource(t *testing.T) {
	setupTestEnv(t)
	e := newTestRouter()

	_, key := getStatus(t, e)
	if r := register(t, e, "admin", "password123", key); r.Success != 200 {
		t.Fatalf("setup registration failed: %+v", r)
	}

	const sources = 20
	const perSource = 5

	type outcome struct {
		source  int
		attempt int
		code    int
		latency time.Duration
	}

	results := make([]outcome, 0, sources*perSource)
	var mu sync.Mutex
	var wg sync.WaitGroup

	for s := 0; s < sources; s++ {
		for a := 0; a < perSource; a++ {
			wg.Add(1)
			go func(s, a int) {
				defer wg.Done()
				ip := fmt.Sprintf("10.0.0.%d", s+1)
				start := time.Now()
				code, _ := login(t, e, "admin", "password123", ip)
				mu.Lock()
				results = append(results, outcome{s, a, code, time.Since(start)})
				mu.Unlock()
			}(s, a)
		}
	}
	wg.Wait()

	// results must map 1:1 to sources: every source got exactly 5 successes
	perSourceOK := map[int]int{}
	latencies := make([]time.Duration, 0, len(results))
	for _, r := range results {
		latencies = append(latencies, r.latency)
		if r.code == 200 {
			perSourceOK[r.source]++
		} else {
			t.Errorf("source %d attempt %d got unexpected code %d", r.source, r.attempt, r.code)
		}
	}
	for s := 0; s < sources; s++ {
		if perSourceOK[s] != perSource {
			t.Errorf("source %d: expected %d successes, got %d", s, perSource, perSourceOK[s])
		}
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95 := latencies[int(float64(len(latencies))*0.95)-1]
	if p95 > 200*time.Millisecond {
		t.Errorf("P95 latency %v exceeds 200ms", p95)
	}

	// 6th attempt from source 1 within the same window -> 429
	code, _ := login(t, e, "admin", "password123", "10.0.0.1")
	if code != 429 {
		t.Fatalf("expected 429 for 6th attempt from same source, got %d", code)
	}

	// a different source is unaffected
	code, _ = login(t, e, "admin", "password123", "10.9.9.9")
	if code != 200 {
		t.Fatalf("expected 200 for a different source, got %d", code)
	}
}

// TestLoginRateLimitWindowRecovery verifies a limited source recovers once
// its window has passed.
func TestLoginRateLimitWindowRecovery(t *testing.T) {
	limiter := newSourceRateLimiter(5, 50*time.Millisecond)

	for i := 0; i < 5; i++ {
		if !limiter.Allow("1.2.3.4") {
			t.Fatalf("attempt %d should be allowed", i+1)
		}
	}
	if limiter.Allow("1.2.3.4") {
		t.Fatal("6th attempt should be limited")
	}
	// other sources unaffected
	if !limiter.Allow("5.6.7.8") {
		t.Fatal("different source should not be limited")
	}

	time.Sleep(60 * time.Millisecond)
	if !limiter.Allow("1.2.3.4") {
		t.Fatal("source should recover after the window")
	}
}

// TestRefreshToken verifies valid refresh tokens are stably exchanged,
// while expired, forged, or non-refresh tokens get 401 and no new tokens.
func TestRefreshToken(t *testing.T) {
	setupTestEnv(t)
	e := newTestRouter()

	_, key := getStatus(t, e)
	if r := register(t, e, "admin", "password123", key); r.Success != 200 {
		t.Fatalf("setup registration failed: %+v", r)
	}

	code, loginResult := login(t, e, "admin", "password123", "192.168.1.10")
	if code != 200 {
		t.Fatalf("setup login failed: %d", code)
	}
	data := loginResult.Data.(map[string]interface{})
	tokenInfo := data["token"].(map[string]interface{})
	refreshToken := tokenInfo["refresh_token"].(string)

	refresh := func(token string) (int, model.Result) {
		rec, result := doJSON(t, e, http.MethodPost, "/v1/users/refresh", map[string]string{
			"refresh_token": token,
		}, nil)
		return rec.Code, result
	}

	// valid refresh token: stable exchange, repeatedly
	current := refreshToken
	for i := 0; i < 3; i++ {
		code, result := refresh(current)
		if code != 200 {
			t.Fatalf("refresh %d failed with %d: %+v", i, code, result)
		}
		data := result.Data.(map[string]interface{})
		if data["access_token"] == "" || data["refresh_token"] == "" {
			t.Fatalf("refresh %d returned incomplete tokens: %+v", i, data)
		}
		current = data["refresh_token"].(string)
	}

	// forged token (signed with a different key) -> 401
	otherPriv, _, err := jwt.GenerateKeyPair()
	if err != nil {
		t.Fatal(err)
	}
	forged, err := jwt.GetRefreshToken("admin", otherPriv, 1)
	if err != nil {
		t.Fatal(err)
	}
	if code, _ := refresh(forged); code != 401 {
		t.Fatalf("expected 401 for forged token, got %d", code)
	}

	// expired refresh token -> 401
	privateKey, _ := service.MyService.User().GetKeyPair()
	expired, err := jwt.GenerateToken("admin", privateKey, 1, "refresh", -time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if code, _ := refresh(expired); code != 401 {
		t.Fatalf("expected 401 for expired token, got %d", code)
	}

	// access token is not a refresh token -> 401
	accessToken := tokenInfo["access_token"].(string)
	if code, _ := refresh(accessToken); code != 401 {
		t.Fatalf("expected 401 for access token used as refresh, got %d", code)
	}

	// garbage -> 401
	if code, _ := refresh("not-a-token"); code != 401 {
		t.Fatalf("expected 401 for garbage token, got %d", code)
	}

	// the original valid token still works after all the failures
	if code, _ := refresh(current); code != 200 {
		t.Fatalf("valid refresh token should still work, got %d", code)
	}
}

// TestRestartPersistence verifies that after a "restart" (new service
// instance on the same DB file) the initialized state and users survive and
// the wizard is not re-entered.
func TestRestartPersistence(t *testing.T) {
	baseDir, dbPath := setupTestEnv(t)
	e := newTestRouter()

	_, key := getStatus(t, e)
	if r := register(t, e, "admin", "password123", key); r.Success != 200 {
		t.Fatalf("setup registration failed: %+v", r)
	}

	// simulate restart: brand-new service instance (new key pair) on same DB
	openServiceOnDB(t, dbPath, filepath.Join(baseDir, "runtime"), filepath.Join(baseDir, "userdata"))
	service.UserRegisterKeys = service.NewRegisterKeyStore()
	e = newTestRouter()

	initialized, key := getStatus(t, e)
	if !initialized {
		t.Fatal("expected initialized=true after restart")
	}
	if key != "" {
		t.Fatalf("expected no key after restart, got %q", key)
	}

	// existing user can still log in
	code, _ := login(t, e, "admin", "password123", "192.168.1.20")
	if code != 200 {
		t.Fatalf("expected login to work after restart, got %d", code)
	}

	// user data directory survived
	user := service.MyService.User().GetUserInfoByUserName("admin")
	dir := config.AppInfo.UserDataPath + "/" + fmt.Sprint(user.Id)
	if st, err := os.Stat(dir); err != nil || !st.IsDir() {
		t.Fatalf("user data dir missing after restart: %s", dir)
	}
}
