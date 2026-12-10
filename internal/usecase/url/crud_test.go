package url

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"

	"github.com/majidgolshadi/url-shortner/internal/domain"
	"github.com/majidgolshadi/url-shortner/internal/id"
	intErr "github.com/majidgolshadi/url-shortner/internal/infrastructure/errors"
	"github.com/majidgolshadi/url-shortner/internal/storage"
)

// repositoryMock implements storage.Repository for unit tests.
// CreateWithinQuota follows the real repository contract: the token allocator
// is invoked only when the simulated quota check passes.
type repositoryMock struct {
	// CreateWithinQuota fields
	createCalls int
	allocCalls  int
	lastBudget  int
	createErr   error
	// budgetExceeded makes CreateWithinQuota return BudgetExceeded without
	// invoking the allocator (mirrors the real conditional quota update).
	budgetExceeded bool

	// Fetch fields
	fetchResult *domain.URL
	fetchErr    error

	// Delete fields
	deleteErr error

	// UpdateOgHTML fields
	updateOGErr  error
	updateOGDone chan struct{} // closed when UpdateOgHTML is called (for goroutine sync)
	updateCalls  int
}

func (mock *repositoryMock) EnsureSchema(_ context.Context) error { return nil }

func (mock *repositoryMock) CreateWithinQuota(_ context.Context, _ string, _ string, _ map[string]string, budget int, alloc storage.TokenAllocator) (string, error) {
	mock.createCalls++
	mock.lastBudget = budget

	if mock.createErr != nil {
		return "", mock.createErr
	}
	if mock.budgetExceeded {
		return "", intErr.BudgetExceededErr
	}
	if alloc != nil {
		mock.allocCalls++
		tok, err := alloc(context.Background())
		if err != nil {
			return "", err
		}
		return tok, nil
	}
	return "token", nil
}

func (mock *repositoryMock) Delete(_ context.Context, _ string) error {
	return mock.deleteErr
}

func (mock *repositoryMock) Fetch(_ context.Context, _ string) (*domain.URL, error) {
	return mock.fetchResult, mock.fetchErr
}

func (mock *repositoryMock) UpdateOgHTML(_ context.Context, _ string, _ string) error {
	mock.updateCalls++
	if mock.updateOGDone != nil {
		defer close(mock.updateOGDone)
	}
	return mock.updateOGErr
}

// errorIDProvider always returns an error from GetNextID.
type errorIDProvider struct{}

func (m *errorIDProvider) GetNextID(_ context.Context) (uint, error) {
	return 0, errors.New("id generation failed")
}

// generatorMock always returns the same token.
type generatorMock struct{}

func (mock *generatorMock) GetToken(_ uint) string {
	return "token"
}

// ogFetcherMock returns a non-empty OG HTML string.
type ogFetcherMock struct{}

func (mock *ogFetcherMock) FetchOgHTML(_ context.Context, _ string) string {
	return `<meta property="og:title" content="Test" />`
}

// emptyOgFetcherMock returns empty string and signals done via channel.
type emptyOgFetcherMock struct {
	done chan struct{}
}

func (m *emptyOgFetcherMock) FetchOgHTML(_ context.Context, _ string) string {
	defer close(m.done)
	return ""
}

// signalingOgFetcherMock returns non-empty HTML and signals done via channel.
type signalingOgFetcherMock struct {
	done chan struct{}
}

func (m *signalingOgFetcherMock) FetchOgHTML(_ context.Context, _ string) string {
	defer close(m.done)
	return `<meta property="og:title" content="Test" />`
}

func testLogger() *logrus.Entry {
	return logrus.NewEntry(logrus.StandardLogger())
}

func newTestIDManager() *id.Manager {
	mng, _ := id.NewManager(context.Background(), id.NewInMemoryRangeManager(1), testLogger())
	return mng
}

// newTestService builds a Service and ensures its background pool is closed
// when the test finishes so worker goroutines do not leak.
func newTestService(t *testing.T, repo storage.Repository, fetcher OgFetcher, budget int, idp IDProvider) *Service {
	t.Helper()
	s := NewService(idp, &generatorMock{}, repo, fetcher, budget, testLogger())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = s.Close(ctx)
	})
	return s
}

const testBudget = 100

// --- Add tests ---

func TestAddURLSuccessfulSave(t *testing.T) {
	repo := &repositoryMock{}
	s := newTestService(t, repo, &ogFetcherMock{}, testBudget, newTestIDManager())

	tok, err := s.Add(context.Background(), "sample-url", nil, "customer-1")
	assert.NoError(t, err)
	assert.Equal(t, "token", tok)
	assert.Equal(t, 1, repo.createCalls)
	assert.Equal(t, 1, repo.allocCalls)
	assert.Equal(t, testBudget, repo.lastBudget)
}

func TestAddURLSuccessfulSaveWithHeaders(t *testing.T) {
	repo := &repositoryMock{}
	s := newTestService(t, repo, &ogFetcherMock{}, testBudget, newTestIDManager())

	headers := map[string]string{
		"X-Custom-Auth": "abc123",
		"X-Source":      "campaign-1",
	}
	_, err := s.Add(context.Background(), "sample-url", headers, "customer-1")
	assert.NoError(t, err)
	assert.Equal(t, 1, repo.createCalls)
}

func TestAddURL_BudgetExceeded(t *testing.T) {
	repo := &repositoryMock{budgetExceeded: true}
	s := newTestService(t, repo, &ogFetcherMock{}, testBudget, newTestIDManager())

	_, err := s.Add(context.Background(), "sample-url", nil, "customer-1")
	assert.ErrorIs(t, err, intErr.BudgetExceededErr)
	assert.Equal(t, 1, repo.createCalls)
	// The quota rejection happens before token allocation.
	assert.Equal(t, 0, repo.allocCalls)
}

func TestAddURL_BudgetPassedToRepository(t *testing.T) {
	repo := &repositoryMock{}
	s := newTestService(t, repo, &ogFetcherMock{}, 5, newTestIDManager())

	_, err := s.Add(context.Background(), "sample-url", nil, "customer-1")
	assert.NoError(t, err)
	assert.Equal(t, 5, repo.lastBudget)
}

func TestAddURL_IDProviderError(t *testing.T) {
	repo := &repositoryMock{}
	s := newTestService(t, repo, &ogFetcherMock{}, testBudget, &errorIDProvider{})

	_, err := s.Add(context.Background(), "sample-url", nil, "customer-1")
	assert.Error(t, err)
	assert.Equal(t, 1, repo.createCalls)
}

func TestAddURL_RepositoryError(t *testing.T) {
	repo := &repositoryMock{createErr: errors.New("db error")}
	s := newTestService(t, repo, &ogFetcherMock{}, testBudget, newTestIDManager())

	_, err := s.Add(context.Background(), "sample-url", nil, "customer-1")
	assert.Error(t, err)
	assert.Equal(t, 1, repo.createCalls)
}

// --- Fetch tests ---

func TestFetch_Success(t *testing.T) {
	expected := &domain.URL{Path: "http://example.com", Token: "tok", CustomerID: "cid"}
	repo := &repositoryMock{fetchResult: expected}
	s := newTestService(t, repo, &ogFetcherMock{}, testBudget, newTestIDManager())

	result, err := s.Fetch(context.Background(), "tok")
	assert.NoError(t, err)
	assert.Equal(t, expected, result)
}

func TestFetch_Error(t *testing.T) {
	repo := &repositoryMock{fetchErr: errors.New("not found")}
	s := newTestService(t, repo, &ogFetcherMock{}, testBudget, newTestIDManager())

	result, err := s.Fetch(context.Background(), "tok")
	assert.Error(t, err)
	assert.Nil(t, result)
}

func TestFetch_DeletedReturnsNotFound(t *testing.T) {
	repo := &repositoryMock{fetchErr: intErr.URLNotFoundErr}
	s := newTestService(t, repo, &ogFetcherMock{}, testBudget, newTestIDManager())

	_, err := s.Fetch(context.Background(), "gone")
	assert.ErrorIs(t, err, intErr.URLNotFoundErr)
}

// --- Delete tests ---

func TestDelete_Success(t *testing.T) {
	repo := &repositoryMock{}
	s := newTestService(t, repo, &ogFetcherMock{}, testBudget, newTestIDManager())

	err := s.Delete(context.Background(), "tok")
	assert.NoError(t, err)
}

func TestDelete_Error(t *testing.T) {
	repo := &repositoryMock{deleteErr: errors.New("delete failed")}
	s := newTestService(t, repo, &ogFetcherMock{}, testBudget, newTestIDManager())

	err := s.Delete(context.Background(), "tok")
	assert.Error(t, err)
}

func TestDelete_DeletedReturnsNotFound(t *testing.T) {
	repo := &repositoryMock{deleteErr: intErr.URLNotFoundErr}
	s := newTestService(t, repo, &ogFetcherMock{}, testBudget, newTestIDManager())

	err := s.Delete(context.Background(), "gone")
	assert.ErrorIs(t, err, intErr.URLNotFoundErr)
}

// --- RefreshOG tests ---

func TestRefreshOG_Success(t *testing.T) {
	repo := &repositoryMock{
		fetchResult: &domain.URL{Path: "http://example.com", Token: "tok"},
	}
	s := newTestService(t, repo, &ogFetcherMock{}, testBudget, newTestIDManager())

	err := s.RefreshOG(context.Background(), "tok")
	assert.NoError(t, err)
	assert.Equal(t, 1, repo.updateCalls)
}

func TestRefreshOG_FetchError(t *testing.T) {
	repo := &repositoryMock{fetchErr: errors.New("not found")}
	s := newTestService(t, repo, &ogFetcherMock{}, testBudget, newTestIDManager())

	err := s.RefreshOG(context.Background(), "tok")
	assert.Error(t, err)
}

func TestRefreshOG_URLDeletedDuringFetch(t *testing.T) {
	// Fetch succeeds (URL existed), but the guarded write reports the row was
	// deleted while the fetch was running.
	repo := &repositoryMock{
		fetchResult: &domain.URL{Path: "http://example.com", Token: "tok"},
		updateOGErr: intErr.URLNotFoundErr,
	}
	s := newTestService(t, repo, &ogFetcherMock{}, testBudget, newTestIDManager())

	err := s.RefreshOG(context.Background(), "tok")
	assert.ErrorIs(t, err, intErr.URLNotFoundErr)
}

func TestRefreshOG_UpdateOGError(t *testing.T) {
	repo := &repositoryMock{
		fetchResult: &domain.URL{Path: "http://example.com", Token: "tok"},
		updateOGErr: errors.New("update failed"),
	}
	s := newTestService(t, repo, &ogFetcherMock{}, testBudget, newTestIDManager())

	err := s.RefreshOG(context.Background(), "tok")
	assert.Error(t, err)
}

// --- fetchAndStoreOgAsync / pool goroutine tests ---

func TestFetchAndStoreOgAsync_EmptyOGHTML(t *testing.T) {
	done := make(chan struct{})
	fetcher := &emptyOgFetcherMock{done: done}
	repo := &repositoryMock{}
	s := newTestService(t, repo, fetcher, testBudget, newTestIDManager())

	_, err := s.Add(context.Background(), "sample-url", nil, "customer-1")
	assert.NoError(t, err)

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("OG fetcher goroutine did not complete in time")
	}
}

func TestFetchAndStoreOgAsync_UpdateOGError(t *testing.T) {
	done := make(chan struct{})
	fetcher := &signalingOgFetcherMock{done: done}
	repo := &repositoryMock{
		createErr:    nil,
		updateOGErr:  errors.New("update failed"),
		updateOGDone: make(chan struct{}),
	}
	s := newTestService(t, repo, fetcher, testBudget, newTestIDManager())

	_, err := s.Add(context.Background(), "sample-url", nil, "customer-1")
	assert.NoError(t, err)

	// wait for ogFetcher to be called first
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("ogFetcher goroutine did not complete in time")
	}
	// then wait for UpdateOgHTML to be called
	select {
	case <-repo.updateOGDone:
	case <-time.After(2 * time.Second):
		t.Fatal("UpdateOgHTML goroutine did not complete in time")
	}
}

func TestAdd_EnqueuesOGJobExactlyOnce(t *testing.T) {
	repo := &repositoryMock{updateOGDone: make(chan struct{})}
	s := newTestService(t, repo, &signalingOgFetcherMock{done: make(chan struct{})}, testBudget, newTestIDManager())

	_, err := s.Add(context.Background(), "sample-url", nil, "customer-1")
	assert.NoError(t, err)

	select {
	case <-repo.updateOGDone:
	case <-time.After(2 * time.Second):
		t.Fatal("expected exactly one OG write")
	}
	assert.Equal(t, 1, repo.updateCalls)
}
