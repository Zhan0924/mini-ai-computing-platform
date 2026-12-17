package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

const (
	workerScanInterval = time.Second
	workerLockTimeout  = 2 * time.Second
	workerCycleTimeout = 5 * time.Second
)

func (s Store) work(ctx context.Context, ready *atomic.Bool) error {
	ready.Store(false)
	defer ready.Store(false)

	wake := make(chan struct{}, 1)
	listenCtx, cancel := context.WithCancel(ctx)
	listenerDone := make(chan struct{})
	go func() {
		defer close(listenerDone)
		s.listenForOperations(listenCtx, wake)
	}()
	defer func() {
		cancel()
		<-listenerDone
	}()

	// LISTEN wakes the first scan after its subscription commits. The timer
	// also drives scans independently of a failed or stalled subscription.
	ticker := time.NewTicker(workerScanInterval)
	defer ticker.Stop()
	recovering, drain := true, false
	for ctx.Err() == nil {
		if !drain {
			select {
			case <-ctx.Done():
				return nil
			case <-ticker.C:
			case <-wake:
			}
		}

		cycleCtx, stopCycle := context.WithTimeout(ctx, workerCycleTimeout)
		processed, err := s.runWorkerCycle(cycleCtx, recovering, workerLockTimeout)
		stopCycle()
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			ready.Store(false)
			if !retryableWorkerError(err) {
				return err
			}
			recovering = true
			slog.Warn("worker scan will retry", "cluster", s.Cluster, "error", err)
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(workerScanInterval):
			}
			drain = true
			continue
		}
		recovering, drain = false, processed
		ready.Store(true)
	}
	return nil
}

func (s Store) listenForOperations(ctx context.Context, wake chan<- struct{}) {
	config := s.Pool.Config().ConnConfig
	for ctx.Err() == nil {
		err := s.listenForOperationsOnce(ctx, config, wake)
		if ctx.Err() != nil {
			return
		}
		slog.Warn("worker notification listener disconnected", "cluster", s.Cluster, "error", err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(workerScanInterval):
		}
	}
}

func (s Store) listenForOperationsOnce(ctx context.Context, config *pgx.ConnConfig, wake chan<- struct{}) error {
	// Own a session, not a checked-out pool connection: queries must keep
	// making progress even when the worker pool has only one connection.
	connectCtx, cancel := context.WithTimeout(ctx, workerLockTimeout)
	defer cancel()
	conn, err := pgx.ConnectConfig(connectCtx, config)
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), workerLockTimeout)
		defer closeCancel()
		_ = conn.Close(closeCtx)
	}()
	if _, err := conn.Exec(connectCtx, `LISTEN platform_operations`); err != nil {
		return err
	}
	cancel()

	signalWorker(wake)
	for {
		notification, err := conn.WaitForNotification(ctx)
		if err != nil {
			return err
		}
		if notification.Payload == s.Cluster {
			signalWorker(wake)
		}
	}
}

func signalWorker(wake chan<- struct{}) {
	select {
	case wake <- struct{}{}:
	default:
	}
}

func retryableWorkerError(err error) bool {
	var serverErr *pgconn.PgError
	if errors.As(err, &serverErr) {
		switch serverErr.Code {
		case "40001", "40P01", "55P03", "57014", "57P01", "57P02", "57P03":
			return true
		}
		return strings.HasPrefix(serverErr.Code, "08") || strings.HasPrefix(serverErr.Code, "53")
	}
	var networkErr net.Error
	return errors.As(err, &networkErr) || errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) || pgconn.SafeToRetry(err)
}
