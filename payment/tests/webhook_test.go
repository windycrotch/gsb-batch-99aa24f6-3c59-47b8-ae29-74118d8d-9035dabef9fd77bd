package tests

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rasadov/EcommerceAPI/payment/internal"
	"github.com/rasadov/EcommerceAPI/payment/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fakeOrderClient is a test double for the order service gRPC client.
type fakeOrderClient struct {
	err       error
	calls     []statusCall
	grpcError bool
}

type statusCall struct {
	orderID uint64
	status  string
}

func (f *fakeOrderClient) UpdateOrderStatus(_ context.Context, orderID uint64, paymentStatus string) error {
	f.calls = append(f.calls, statusCall{orderID, paymentStatus})
	if f.grpcError {
		return status.Error(codes.Unavailable, "order service down")
	}
	return f.err
}

func newWebhookSetup(t *testing.T, orderClient internal.OrderStatusUpdater) (
	*internal.WebhookServer, *MockRepository, *MockPaymentClient,
) {
	t.Helper()
	mockRepo := new(MockRepository)
	mockClient := new(MockPaymentClient)
	service := internal.NewPaymentService(mockClient, mockRepo)
	server := internal.NewWebhookServer(service, orderClient)
	return server, mockRepo, mockClient
}

func successTransaction() *models.Transaction {
	return &models.Transaction{
		PaymentId: "pay-100",
		OrderId:   77,
		Status:    models.Success.String(),
	}
}

func TestWebhook_SuccessReturns200AndPropagatesPaid(t *testing.T) {
	orderClient := &fakeOrderClient{}
	server, mockRepo, mockClient := newWebhookSetup(t, orderClient)

	txn := successTransaction()
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/webhook/payment", nil)

	mockClient.On("HandleWebhook", mock.Anything, r).Return(txn, nil).Once()
	mockRepo.On("RegisterTransaction", mock.Anything, txn).Return(nil).Once()

	server.HandlePaymentWebhook(w, r)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, []statusCall{{77, "paid"}}, orderClient.calls)
	mockClient.AssertExpectations(t)
	mockRepo.AssertExpectations(t)
}

func TestWebhook_DuplicateCallbackStillConvergesOnce(t *testing.T) {
	orderClient := &fakeOrderClient{}
	server, mockRepo, mockClient := newWebhookSetup(t, orderClient)

	incoming := successTransaction()
	stored := &models.Transaction{PaymentId: "pay-100", OrderId: 77, Status: models.Success.String()}
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/webhook/payment", nil)

	mockClient.On("HandleWebhook", mock.Anything, r).Return(incoming, nil).Once()
	mockRepo.On("RegisterTransaction", mock.Anything, incoming).Return(internal.ErrTransactionDuplicate).Once()
	mockRepo.On("GetTransactionByPaymentID", mock.Anything, "pay-100").Return(stored, nil).Once()

	server.HandlePaymentWebhook(w, r)

	assert.Equal(t, http.StatusOK, w.Code)
	// The duplicate still re-asserts order status, but the order-side state
	// machine makes that call a no-op (covered in the order service tests).
	assert.Equal(t, []statusCall{{77, "paid"}}, orderClient.calls)
}

func TestWebhook_InvalidSignatureReturns400(t *testing.T) {
	orderClient := &fakeOrderClient{}
	server, _, mockClient := newWebhookSetup(t, orderClient)

	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/webhook/payment", nil)
	mockClient.On("HandleWebhook", mock.Anything, r).
		Return((*models.Transaction)(nil), errors.New("bad signature")).Once()

	server.HandlePaymentWebhook(w, r)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Empty(t, orderClient.calls, "invalid webhook must not reach the order service")
}

func TestWebhook_UnknownTransactionStatusReturns400(t *testing.T) {
	orderClient := &fakeOrderClient{}
	server, mockRepo, mockClient := newWebhookSetup(t, orderClient)

	txn := &models.Transaction{PaymentId: "pay-101", OrderId: 78, Status: "mystery"}
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/webhook/payment", nil)

	mockClient.On("HandleWebhook", mock.Anything, r).Return(txn, nil).Once()
	mockRepo.On("RegisterTransaction", mock.Anything, txn).Return(nil).Once()

	server.HandlePaymentWebhook(w, r)

	assert.Equal(t, http.StatusBadRequest, w.Code)
	assert.Empty(t, orderClient.calls)
}

func TestWebhook_OrderServiceOutageReturns502ForRetry(t *testing.T) {
	orderClient := &fakeOrderClient{grpcError: true}
	server, mockRepo, mockClient := newWebhookSetup(t, orderClient)

	txn := successTransaction()
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/webhook/payment", nil)

	mockClient.On("HandleWebhook", mock.Anything, r).Return(txn, nil).Once()
	mockRepo.On("RegisterTransaction", mock.Anything, txn).Return(nil).Once()

	server.HandlePaymentWebhook(w, r)

	assert.Equal(t, http.StatusBadGateway, w.Code)
	assert.Len(t, orderClient.calls, 1)
}

func TestWebhook_PersistenceFailureReturns503(t *testing.T) {
	orderClient := &fakeOrderClient{}
	server, mockRepo, mockClient := newWebhookSetup(t, orderClient)

	txn := successTransaction()
	w := httptest.NewRecorder()
	r := httptest.NewRequest(http.MethodPost, "/webhook/payment", nil)

	mockClient.On("HandleWebhook", mock.Anything, r).Return(txn, nil).Once()
	mockRepo.On("RegisterTransaction", mock.Anything, txn).Return(errors.New("db unavailable")).Once()

	server.HandlePaymentWebhook(w, r)

	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
	assert.Empty(t, orderClient.calls)
}
