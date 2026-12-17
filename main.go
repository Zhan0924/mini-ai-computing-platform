package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Zhan0924/mini-ai-computing-platform/internal/scheduler"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, context.Canceled) {
		log.Fatal(err)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: platform api|worker|migrate|configure|replay")
	}
	switch args[0] {
	case "replay":
		return scheduler.Replay(args[1:], os.Stdout)
	case "api", "worker", "migrate", "configure":
	default:
		return fmt.Errorf("unknown command: %q", args[0])
	}
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return errors.New("DATABASE_URL required")
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return errors.New("invalid database configuration")
	}
	defer pool.Close()
	s := Store{Pool: pool, Cluster: "local", Tenant: "local"}
	switch args[0] {
	case "migrate":
		return migrate(ctx, pool)
	case "configure":
		s.Tenant = "system"
		return s.configure(ctx)
	default:
		return s.serve(ctx, args[0])
	}
}

func (s Store) configure(ctx context.Context) error {
	policy := os.Getenv("SCHEDULER_POLICY")
	if policy == "" {
		return nil
	}
	if !scheduler.ValidPolicy(policy) {
		return fmt.Errorf("unknown policy: %q", policy)
	}
	id, err := uuid.Parse(os.Getenv("RELEASE_ID"))
	if err != nil {
		return errors.New("set RELEASE_ID to a new UUID for this policy change")
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	log.Printf("release_id=%s policy=%s", id, policy)
	payload, _ := json.Marshal(map[string]string{"policy": policy})
	op, err := s.accept(ctx, id.String(), "", "configure", payload)
	if err != nil {
		return err
	}
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for op.State == "PENDING" {
		select {
		case <-ctx.Done():
			return fmt.Errorf("outcome unknown; retry with RELEASE_ID=%s: %w", id, ctx.Err())
		case <-tick.C:
		}
		op, err = s.operation(ctx, op.ID)
		if err != nil {
			return err
		}
	}
	if op.State != "APPLIED" {
		return fmt.Errorf("configuration rejected: %s", op.ID)
	}
	log.Printf("applied operation=%s", op.ID)
	return nil
}

func (s Store) serve(ctx context.Context, mode string) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	mux := http.NewServeMux()
	var ready atomic.Bool
	workDone := make(chan error, 1)
	if mode == "worker" {
		go func() { workDone <- s.work(ctx, &ready) }()
	} else {
		mux.Handle("/api/", http.NewCrossOriginProtection().Handler(s.handler()))
		mux.Handle("/", frontend())
		if _, err := s.capacity(ctx); err != nil {
			return err
		}
		ready.Store(true)
	}
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		check, stop := context.WithTimeout(r.Context(), time.Second)
		defer stop()
		if !ready.Load() || s.Pool.Ping(check) != nil {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(200)
	})
	addr := os.Getenv("HTTP_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8080"
		if mode == "worker" {
			addr = "127.0.0.1:8081"
		}
	}
	srv := http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 8 * time.Second, IdleTimeout: 60 * time.Second}
	httpDone := make(chan error, 1)
	go func() { httpDone <- srv.ListenAndServe() }()
	log.Printf("mode=%s listen=%s", mode, addr)
	var err error
	workerActive := mode == "worker"
	select {
	case <-ctx.Done():
	case err = <-httpDone:
	case err = <-workDone:
		workerActive = false
	}
	cancel()
	shutdown, stop := context.WithTimeout(context.Background(), 6*time.Second)
	defer stop()
	if e := srv.Shutdown(shutdown); e != nil {
		return e
	}
	if workerActive {
		select {
		case <-workDone:
		case <-shutdown.Done():
			return shutdown.Err()
		}
	}
	return err
}
