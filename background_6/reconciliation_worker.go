package background

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"flash-booking-engine/application_2/domain"
	"flash-booking-engine/application_2/repository"
	"flash-booking-engine/payment_5"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

type ClaimedPayment struct {
	PaymentID string
	BookingID string
	Amount    int64
	Status    string
}

type ReconciliationWorker struct {
	workerID      string
	pool          *pgxpool.Pool
	bookingRepo   *repository.BookingRepository
	gateway       payment.Gateway
	logger        *slog.Logger
	interval      time.Duration
	leaseDuration time.Duration
}

func NewReconciliationWorker(pool *pgxpool.Pool, repo *repository.BookingRepository, gateway payment.Gateway, logger *slog.Logger, interval time.Duration) *ReconciliationWorker {
	return &ReconciliationWorker{
		workerID:      "recon-" + uuid.NewString(),
		pool:          pool,
		bookingRepo:   repo,
		gateway:       gateway,
		logger:        logger,
		interval:      interval,
		leaseDuration: 30 * time.Second,
	}
}

func (w *ReconciliationWorker) WorkerID() string {
	return w.workerID
}

func (w *ReconciliationWorker) Start(ctx context.Context) {
	ticker := time.NewTicker(w.interval)
	defer ticker.Stop()

	w.logger.Info("payment reconciliation worker started", "worker_id", w.workerID, "interval", w.interval.String())

	for {
		select {
		case <-ctx.Done():
			w.logger.Info("payment reconciliation worker stopping", "worker_id", w.workerID)
			return
		case <-ticker.C:
			w.reconcile(ctx)
		}
	}
}

// claimPayments atomically claims eligible payments using CTE + FOR UPDATE SKIP LOCKED
func (w *ReconciliationWorker) claimPayments(ctx context.Context, limit int) ([]ClaimedPayment, error) {
	claimQuery := `
		WITH claimable AS (
			SELECT payment_id 
			FROM payments 
			WHERE (
					status = 'IN_DOUBT' 
					OR (status = 'INITIATED' AND created_at < CURRENT_TIMESTAMP - INTERVAL '30 seconds')
				  )
			  AND (reconcile_after IS NULL OR reconcile_after <= CURRENT_TIMESTAMP)
			  AND (reconcile_locked_until IS NULL OR reconcile_locked_until < CURRENT_TIMESTAMP)
			ORDER BY COALESCE(reconcile_after, created_at) ASC
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE payments p
		SET reconcile_locked_by = $2,
			reconcile_locked_until = CURRENT_TIMESTAMP + ($3 * INTERVAL '1 second'),
			updated_at = CURRENT_TIMESTAMP
		FROM claimable c
		WHERE p.payment_id = c.payment_id
		RETURNING p.payment_id, p.booking_id, p.amount_cents, p.status;
	`

	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin claim tx: %w", err)
	}
	defer tx.Rollback(ctx)

	leaseSecs := int(w.leaseDuration.Seconds())
	if leaseSecs <= 0 {
		leaseSecs = 30
	}

	rows, err := tx.Query(ctx, claimQuery, limit, w.workerID, leaseSecs)
	if err != nil {
		return nil, fmt.Errorf("execute claim query: %w", err)
	}
	defer rows.Close()

	var items []ClaimedPayment
	for rows.Next() {
		var it ClaimedPayment
		if err := rows.Scan(&it.PaymentID, &it.BookingID, &it.Amount, &it.Status); err == nil {
			items = append(items, it)
		}
	}
	rows.Close()

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit claim tx: %w", err)
	}

	return items, nil
}

// releasePaymentWithBackoff releases lease and pushes unresolved record back with backoff
func (w *ReconciliationWorker) releasePaymentWithBackoff(ctx context.Context, paymentID string, backoff time.Duration) {
	backoffSecs := int(backoff.Seconds())
	if backoffSecs <= 0 {
		backoffSecs = 60
	}

	releaseQuery := `
		UPDATE payments 
		SET reconcile_locked_by = NULL,
			reconcile_locked_until = NULL,
			reconcile_after = CURRENT_TIMESTAMP + ($1 * INTERVAL '1 second'),
			updated_at = CURRENT_TIMESTAMP
		WHERE payment_id = $2 
		  AND reconcile_locked_by = $3;
	`
	_, err := w.pool.Exec(ctx, releaseQuery, backoffSecs, paymentID, w.workerID)
	if err != nil {
		w.logger.Error("failed to release payment lease with backoff", "payment_id", paymentID, "error", err)
	}
}

func (w *ReconciliationWorker) reconcile(ctx context.Context) {
	reconcileCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	// 1. Atomically claim up to 10 payments under lease
	items, err := w.claimPayments(reconcileCtx, 10)
	if err != nil {
		w.logger.Error("failed to claim payments for reconciliation", "worker_id", w.workerID, "error", err)
		return
	}

	if len(items) == 0 {
		return
	}

	for _, it := range items {
		// 2. Perform Gateway inquiry OUTSIDE database transactions while holding lease
		inquireCtx, inqCancel := context.WithTimeout(reconcileCtx, 5*time.Second)
		txRecord, err := w.gateway.Inquire(inquireCtx, it.PaymentID)
		inqCancel()

		if err != nil {
			w.logger.Warn("gateway inquiry failed, releasing lease with backoff", "payment_id", it.PaymentID, "error", err)
			w.releasePaymentWithBackoff(reconcileCtx, it.PaymentID, 1*time.Minute)
			continue
		}

		if txRecord == nil {
			w.logger.Warn("gateway returned no record for payment reference, releasing with backoff", "payment_id", it.PaymentID)
			w.releasePaymentWithBackoff(reconcileCtx, it.PaymentID, 1*time.Minute)
			continue
		}

		// 3. Open short ACID transaction to apply verified gateway status
		// Critical: verify lease ownership AND unexpired lease before applying mutations
		dbTx, err := w.pool.Begin(reconcileCtx)
		if err != nil {
			w.logger.Error("failed to begin settlement tx", "payment_id", it.PaymentID, "error", err)
			w.releasePaymentWithBackoff(reconcileCtx, it.PaymentID, 30*time.Second)
			continue
		}

		var currentPaymentStatus string
		err = dbTx.QueryRow(reconcileCtx, `
			SELECT status 
			FROM payments 
			WHERE payment_id = $1 
			  AND reconcile_locked_by = $2 
			  AND reconcile_locked_until > CURRENT_TIMESTAMP
			FOR UPDATE;`, it.PaymentID, w.workerID).Scan(&currentPaymentStatus)
		if err != nil {
			// Lease was lost or expired and claimed by another worker: abort!
			w.logger.Warn("lease lost or expired during settlement, aborting", "payment_id", it.PaymentID, "worker_id", w.workerID)
			_ = dbTx.Rollback(reconcileCtx)
			continue
		}

		if currentPaymentStatus == "SUCCESS" || currentPaymentStatus == "FAILED" {
			_ = dbTx.Rollback(reconcileCtx)
			continue
		}

		if txRecord.Status == "SUCCESS" {
			booking, err := w.bookingRepo.GetBookingForUpdate(reconcileCtx, dbTx, it.BookingID)
			if err != nil {
				w.logger.Error("failed to lock booking for reconciliation", "booking_id", it.BookingID, "error", err)
				_ = dbTx.Rollback(reconcileCtx)
				w.releasePaymentWithBackoff(reconcileCtx, it.PaymentID, 30*time.Second)
				continue
			}

			if booking.Status == domain.StatusHeld && !booking.IsExpiredAt(time.Now()) {
				// Booking hold still valid: complete booking & seats
				_ = w.bookingRepo.UpdateBookingStatus(reconcileCtx, dbTx, it.BookingID, domain.StatusPaid, booking.Version)
				_ = w.bookingRepo.UpdateBookingStatus(reconcileCtx, dbTx, it.BookingID, domain.StatusConfirmed, booking.Version+1)
				_, _ = dbTx.Exec(reconcileCtx, `
					UPDATE event_seats 
					SET status = 'BOOKED', version = version + 1, updated_at = CURRENT_TIMESTAMP 
					WHERE event_seat_id IN (
						SELECT event_seat_id FROM booking_seats WHERE booking_id = $1
					);`, it.BookingID)

				// Clear lease in the same transaction that finalizes SUCCESS
				_, _ = dbTx.Exec(reconcileCtx, `
					UPDATE payments 
					SET status = 'SUCCESS', 
						gateway_transaction_id = $2, 
						reconcile_locked_by = NULL,
						reconcile_locked_until = NULL,
						updated_at = CURRENT_TIMESTAMP 
					WHERE payment_id = $1;`, it.PaymentID, txRecord.GatewayTransactionID)

				if err := dbTx.Commit(reconcileCtx); err != nil {
					w.logger.Error("failed to commit reconciliation confirmation", "payment_id", it.PaymentID, "error", err)
					continue
				}
				w.logger.Info("reconciled unconfirmed payment to CONFIRMED", "booking_id", it.BookingID, "payment_id", it.PaymentID, "worker_id", w.workerID)
			} else {
				// Booking hold expired: trigger Auto-Refund
				refundID := fmt.Sprintf("rfnd-%d", time.Now().UnixNano())
				_, _ = dbTx.Exec(reconcileCtx, `
					INSERT INTO refunds (refund_id, payment_id, amount_cents, status, reason, created_at, updated_at) 
					VALUES ($1, $2, $3, 'REFUND_PENDING', 'Reconciliation: payment charged after expiration', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP);`,
					refundID, it.PaymentID, it.Amount,
				)

				// Clear lease in the same transaction that finalizes SUCCESS
				_, _ = dbTx.Exec(reconcileCtx, `
					UPDATE payments 
					SET status = 'SUCCESS', 
						gateway_transaction_id = $2, 
						reconcile_locked_by = NULL,
						reconcile_locked_until = NULL,
						updated_at = CURRENT_TIMESTAMP 
					WHERE payment_id = $1;`, it.PaymentID, txRecord.GatewayTransactionID)

				if err := dbTx.Commit(reconcileCtx); err != nil {
					w.logger.Error("failed to commit reconciliation refund", "payment_id", it.PaymentID, "error", err)
					continue
				}

				// Execute refund with gateway
				_, _ = w.gateway.Refund(reconcileCtx, payment.RefundRequest{
					PaymentID:            it.PaymentID,
					GatewayTransactionID: txRecord.GatewayTransactionID,
					AmountCents:          it.Amount,
					Reason:               "Auto-refund: booking hold expired before reconciliation",
				})

				w.logger.Info("reconciled unconfirmed payment to REFUND_PENDING (hold expired)", "booking_id", it.BookingID, "payment_id", it.PaymentID)
			}
		} else if txRecord.Status == "FAILED" {
			// Gateway explicitly confirms transaction failure: clear lease and mark FAILED
			_, _ = dbTx.Exec(reconcileCtx, `
				UPDATE payments 
				SET status = 'FAILED', 
					gateway_transaction_id = $2, 
					reconcile_locked_by = NULL,
					reconcile_locked_until = NULL,
					updated_at = CURRENT_TIMESTAMP 
				WHERE payment_id = $1;`, it.PaymentID, txRecord.GatewayTransactionID)

			_ = dbTx.Commit(reconcileCtx)
			w.logger.Info("reconciled unconfirmed payment to FAILED", "payment_id", it.PaymentID)
		} else {
			_ = dbTx.Rollback(reconcileCtx)
			w.releasePaymentWithBackoff(reconcileCtx, it.PaymentID, 1*time.Minute)
		}
	}
}
