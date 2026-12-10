package url

import (
	"context"
	"time"

	"github.com/sirupsen/logrus"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	otelmetric "go.opentelemetry.io/otel/metric"

	"github.com/majidgolshadi/url-shortner/internal/domain"
	intErr "github.com/majidgolshadi/url-shortner/internal/infrastructure/errors"
	intLogger "github.com/majidgolshadi/url-shortner/internal/infrastructure/logger"
	"github.com/majidgolshadi/url-shortner/internal/infrastructure/telemetry"
	"github.com/majidgolshadi/url-shortner/internal/storage"
	"github.com/majidgolshadi/url-shortner/internal/token"
)

// OgFetcher abstracts Open Graph metadata fetching.
type OgFetcher interface {
	FetchOgHTML(ctx context.Context, targetURL string) string
}

// IDProvider abstracts ID generation for testability.
type IDProvider interface {
	GetNextID(ctx context.Context) (uint, error)
}

// Service handles URL shortening business logic.
type Service struct {
	idProvider     IDProvider
	tokenGenerator token.Generator
	repository     storage.Repository
	ogFetcher      OgFetcher
	budget         int
	logger         *logrus.Entry

	// ogPool owns bounded background preview fetching and its shutdown lifecycle.
	ogPool *ogPool

	// metrics
	addCounter    otelmetric.Int64Counter
	addErrCounter otelmetric.Int64Counter
	addDuration   otelmetric.Float64Histogram

	fetchCounter    otelmetric.Int64Counter
	fetchErrCounter otelmetric.Int64Counter
	fetchDuration   otelmetric.Float64Histogram

	deleteCounter    otelmetric.Int64Counter
	deleteErrCounter otelmetric.Int64Counter
	deleteDuration   otelmetric.Float64Histogram
}

// NewService creates a new URL service.
func NewService(idProvider IDProvider, tokenGenerator token.Generator, repository storage.Repository, ogFetcher OgFetcher, budget int, logger *logrus.Entry) *Service {
	meter := telemetry.Meter("url-shortener/usecase/url")

	addCounter, _ := meter.Int64Counter("url.add.total",
		otelmetric.WithDescription("Total number of URL shorten operations"))
	addErrCounter, _ := meter.Int64Counter("url.add.errors",
		otelmetric.WithDescription("Total number of URL shorten errors"))
	addDuration, _ := meter.Float64Histogram("url.add.duration_ms",
		otelmetric.WithDescription("Duration of URL shorten operations in milliseconds"),
		otelmetric.WithUnit("ms"))

	fetchCounter, _ := meter.Int64Counter("url.fetch.total",
		otelmetric.WithDescription("Total number of URL fetch operations"))
	fetchErrCounter, _ := meter.Int64Counter("url.fetch.errors",
		otelmetric.WithDescription("Total number of URL fetch errors"))
	fetchDuration, _ := meter.Float64Histogram("url.fetch.duration_ms",
		otelmetric.WithDescription("Duration of URL fetch operations in milliseconds"),
		otelmetric.WithUnit("ms"))

	deleteCounter, _ := meter.Int64Counter("url.delete.total",
		otelmetric.WithDescription("Total number of URL delete operations"))
	deleteErrCounter, _ := meter.Int64Counter("url.delete.errors",
		otelmetric.WithDescription("Total number of URL delete errors"))
	deleteDuration, _ := meter.Float64Histogram("url.delete.duration_ms",
		otelmetric.WithDescription("Duration of URL delete operations in milliseconds"),
		otelmetric.WithUnit("ms"))

	return &Service{
		idProvider:       idProvider,
		tokenGenerator:   tokenGenerator,
		repository:       repository,
		ogFetcher:        ogFetcher,
		budget:           budget,
		logger:           logger,
		ogPool:           newOGPool(ogFetcher, repository, logger),
		addCounter:       addCounter,
		addErrCounter:    addErrCounter,
		addDuration:      addDuration,
		fetchCounter:     fetchCounter,
		fetchErrCounter:  fetchErrCounter,
		fetchDuration:    fetchDuration,
		deleteCounter:    deleteCounter,
		deleteErrCounter: deleteErrCounter,
		deleteDuration:   deleteDuration,
	}
}

// Close converges background OG fetch work. It is safe to call at process
// shutdown and blocks until all worker goroutines have exited or ctx expires.
func (s *Service) Close(ctx context.Context) error {
	return s.ogPool.Close(ctx)
}

// Add creates a shortened URL with optional custom headers for the given customer.
//
// The budget decision and the insert happen in one database transaction inside
// the repository: the customer's quota counter is conditionally incremented and
// the row inserted atomically, so any number of concurrent requests can never
// exceed the configured budget. The token (and thus an ID from the range
// manager) is allocated only after the quota slot is reserved; a 402 rejection
// therefore consumes no ID and leaves no record.
func (s *Service) Add(ctx context.Context, url string, headers map[string]string, customerID string) (string, error) {
	ctx, span := telemetry.Tracer("url-shortener/usecase/url").Start(ctx, "Service.Add")
	defer span.End()

	start := time.Now()
	s.addCounter.Add(ctx, 1)

	log := intLogger.WithContext(ctx, s.logger).WithFields(logrus.Fields{
		"url":         url,
		"customer_id": customerID,
	})
	log.Info("shortening URL")

	span.SetAttributes(attribute.String("url.original", url))

	allocToken := func(allocCtx context.Context) (string, error) {
		identifier, err := s.idProvider.GetNextID(allocCtx)
		if err != nil {
			return "", err
		}
		return s.tokenGenerator.GetToken(identifier), nil
	}

	tok, err := s.repository.CreateWithinQuota(ctx, customerID, url, headers, s.budget, allocToken)
	if err != nil {
		s.addErrCounter.Add(ctx, 1)
		span.RecordError(err)
		if intErr.BudgetExceededErr.Is(err) {
			span.SetStatus(codes.Error, "budget exceeded")
			log.Warn("customer has reached URL budget limit")
		} else {
			span.SetStatus(codes.Error, "failed to create URL")
			log.WithError(err).Error("failed to create URL")
		}
		s.addDuration.Record(ctx, float64(time.Since(start).Milliseconds()))
		return "", err
	}

	span.SetAttributes(attribute.String("url.token", tok))
	span.SetStatus(codes.Ok, "URL shortened successfully")
	log.WithField("token", tok).Info("URL shortened successfully")
	s.addDuration.Record(ctx, float64(time.Since(start).Milliseconds()))

	// OG fetch is async via the bounded lifecycle-aware pool so creation
	// latency is not bound by external HTTP calls and background work cannot
	// outlive or write back to a deleted URL.
	s.ogPool.submit(ogJob{token: tok, originalURL: url})

	return tok, nil
}

// Delete removes a shortened URL by token. The repository deletes the row and
// releases the customer's quota slot in the same transaction, so the budget is
// available again as soon as the HTTP response is returned.
func (s *Service) Delete(ctx context.Context, token string) error {
	ctx, span := telemetry.Tracer("url-shortener/usecase/url").Start(ctx, "Service.Delete")
	defer span.End()

	start := time.Now()
	s.deleteCounter.Add(ctx, 1)

	log := intLogger.WithContext(ctx, s.logger).WithField("token", token)
	log.Info("deleting URL")

	span.SetAttributes(attribute.String("url.token", token))

	err := s.repository.Delete(ctx, token)
	if err != nil {
		s.deleteErrCounter.Add(ctx, 1)
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to delete URL")
		log.WithError(err).Error("failed to delete URL")
		s.deleteDuration.Record(ctx, float64(time.Since(start).Milliseconds()))
		return err
	}

	span.SetStatus(codes.Ok, "URL deleted successfully")
	log.Info("URL deleted successfully")
	s.deleteDuration.Record(ctx, float64(time.Since(start).Milliseconds()))
	return nil
}

// RefreshOG re-fetches Open Graph metadata from the original URL and updates the stored data.
// A missing/deleted URL yields intErr.URLNotFoundErr and no write.
func (s *Service) RefreshOG(ctx context.Context, token string) error {
	ctx, span := telemetry.Tracer("url-shortener/usecase/url").Start(ctx, "Service.RefreshOG")
	defer span.End()

	log := intLogger.WithContext(ctx, s.logger).WithField("token", token)
	log.Info("refreshing OG metadata")

	span.SetAttributes(attribute.String("url.token", token))

	urlData, err := s.repository.Fetch(ctx, token)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to fetch URL for OG refresh")
		log.WithError(err).Error("failed to fetch URL for OG refresh")
		return err
	}

	ogHTML := s.ogFetcher.FetchOgHTML(ctx, urlData.Path)

	if err = s.repository.UpdateOgHTML(ctx, token, ogHTML); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to update OG HTML")
		log.WithError(err).Error("failed to update OG HTML")
		return err
	}

	span.SetStatus(codes.Ok, "OG metadata refreshed successfully")
	log.Info("OG metadata refreshed successfully")
	return nil
}

// Fetch retrieves a shortened URL by token.
func (s *Service) Fetch(ctx context.Context, token string) (*domain.URL, error) {
	ctx, span := telemetry.Tracer("url-shortener/usecase/url").Start(ctx, "Service.Fetch")
	defer span.End()

	start := time.Now()
	s.fetchCounter.Add(ctx, 1)

	log := intLogger.WithContext(ctx, s.logger).WithField("token", token)
	log.Debug("fetching URL")

	span.SetAttributes(attribute.String("url.token", token))

	result, err := s.repository.Fetch(ctx, token)
	if err != nil {
		s.fetchErrCounter.Add(ctx, 1)
		span.RecordError(err)
		span.SetStatus(codes.Error, "failed to fetch URL")
		log.WithError(err).Error("failed to fetch URL")
		s.fetchDuration.Record(ctx, float64(time.Since(start).Milliseconds()))
		return nil, err
	}

	span.SetStatus(codes.Ok, "URL fetched successfully")
	span.SetAttributes(attribute.String("url.original", result.Path))
	log.WithField("url", result.Path).Debug("URL fetched successfully")
	s.fetchDuration.Record(ctx, float64(time.Since(start).Milliseconds()))
	return result, nil
}
