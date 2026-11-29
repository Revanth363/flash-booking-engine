package payment

import (
	"context"
	"fmt"
	"sync"
	"time"
)

type MockGatewayMode string

const (
	ModeSuccess             MockGatewayMode = "SUCCESS"
	ModeFailure             MockGatewayMode = "FAILURE"
	ModeTimeout             MockGatewayMode = "TIMEOUT"
	ModeSuccessResponseLost MockGatewayMode = "SUCCESS_RESPONSE_LOST"
)

type MockGateway struct {
	mu           sync.Mutex
	mode         MockGatewayMode
	transactions map[string]*GatewayTransaction // Keyed strictly by MerchantReference
}

func NewMockGateway(mode MockGatewayMode) *MockGateway {
	return &MockGateway{
		mode:         mode,
		transactions: make(map[string]*GatewayTransaction),
	}
}

func (m *MockGateway) SetMode(mode MockGatewayMode) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.mode = mode
}

func (m *MockGateway) Charge(ctx context.Context, req ChargeRequest) (*ChargeResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if req.MerchantReference == "" {
		return nil, ErrMissingMerchantReference
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	// 1. Idempotency Check: if reference exists, validate identical payload
	if existing, exists := m.transactions[req.MerchantReference]; exists {
		if existing.AmountCents != req.AmountCents || existing.Currency != req.Currency || existing.BookingID != req.BookingID {
			return nil, ErrIdempotencyConflict
		}

		if existing.Status == "SUCCESS" {
			return &ChargeResponse{
				GatewayTransactionID: existing.GatewayTransactionID,
				Status:               existing.Status,
				ProcessedAt:          existing.ProcessedAt,
			}, nil
		}
		if existing.Status == "FAILED" {
			return nil, ErrPaymentFailed
		}
	}

	switch m.mode {
	case ModeSuccessResponseLost:
		// Succeeded on gateway ledger, but connection drops before response reaches API
		txID := fmt.Sprintf("gtx_%d", time.Now().UnixNano())
		tx := &GatewayTransaction{
			MerchantReference:    req.MerchantReference,
			BookingID:            req.BookingID,
			GatewayTransactionID: txID,
			AmountCents:          req.AmountCents,
			Currency:             req.Currency,
			Status:               "SUCCESS",
			ProcessedAt:          time.Now(),
		}
		m.transactions[req.MerchantReference] = tx

		// Return timeout regardless of context cancellation
		return nil, ErrGatewayTimeout

	case ModeTimeout:
		// Gateway timed out with NO transaction recorded
		return nil, ErrGatewayTimeout

	case ModeFailure:
		txID := fmt.Sprintf("gtx_%d", time.Now().UnixNano())
		m.transactions[req.MerchantReference] = &GatewayTransaction{
			MerchantReference:    req.MerchantReference,
			BookingID:            req.BookingID,
			GatewayTransactionID: txID,
			AmountCents:          req.AmountCents,
			Currency:             req.Currency,
			Status:               "FAILED",
			ProcessedAt:          time.Now(),
		}
		return nil, ErrPaymentFailed

	case ModeSuccess:
		txID := fmt.Sprintf("gtx_%d", time.Now().UnixNano())
		tx := &GatewayTransaction{
			MerchantReference:    req.MerchantReference,
			BookingID:            req.BookingID,
			GatewayTransactionID: txID,
			AmountCents:          req.AmountCents,
			Currency:             req.Currency,
			Status:               "SUCCESS",
			ProcessedAt:          time.Now(),
		}
		m.transactions[req.MerchantReference] = tx

		return &ChargeResponse{
			GatewayTransactionID: txID,
			Status:               "SUCCESS",
			ProcessedAt:          tx.ProcessedAt,
		}, nil

	default:
		return nil, ErrUnsupportedGatewayMode
	}
}

func (m *MockGateway) Refund(ctx context.Context, req RefundRequest) (*RefundResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	refID := fmt.Sprintf("rfnd_%d", time.Now().UnixNano())

	return &RefundResponse{
		GatewayRefundID: refID,
		Status:          "REFUNDED",
		ProcessedAt:     time.Now(),
	}, nil
}

func (m *MockGateway) Inquire(ctx context.Context, merchantReference string) (*GatewayTransaction, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if merchantReference == "" {
		return nil, ErrMissingMerchantReference
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	tx, exists := m.transactions[merchantReference]
	if !exists {
		return nil, nil // Nil indicates transaction was never recorded on gateway
	}

	// Defensive shallow copy: caller cannot mutate internal gateway map
	txCopy := *tx
	return &txCopy, nil
}
