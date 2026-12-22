package main

import (
	"context"
	"database/sql"
	"errors"
	"github.com/go-sql-driver/mysql"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
)

func secret(key string) string {
	b, e := os.ReadFile(os.Getenv(key))
	if e != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}
func run() error {
	group := os.Getenv("CLUSTER_ID")
	c, e := connect(os.Getenv("PEERS"), group, os.Getenv("TLS_DIR"))
	if e != nil {
		return e
	}
	defer c.close()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if len(os.Args) > 1 && os.Args[1] == "status" {
		return c.status(ctx)
	}
	dev := os.Getenv("DEVELOPMENT") == "true"
	dsn, e := mysql.ParseDSN(secret("DSN_FILE"))
	if e != nil || dsn.DBName == "" || (!dev && dsn.TLSConfig != "true") {
		return invalid
	}
	dsn.Timeout = 3 * time.Second
	dsn.ReadTimeout = 5 * time.Second
	dsn.WriteTimeout = 5 * time.Second
	conn, e := mysql.NewConnector(dsn)
	if e != nil {
		return e
	}
	db := sql.OpenDB(conn)
	defer db.Close()
	db.SetMaxOpenConns(24)
	db.SetConnMaxLifetime(5 * time.Minute)
	if _, e = db.ExecContext(ctx, schema); e != nil {
		return e
	}
	keys, e := loadKeys(group, os.Getenv("KEY_VERSION"), os.Getenv("KEY_FILE"))
	if e != nil {
		return e
	}
	a := &api{db: db, vault: keys, raft: c, token: secret("TOKEN_FILE")}
	if len(a.token) < 32 || os.Getenv("HTTP_ADDR") == "" {
		return invalid
	}
	server := &http.Server{Addr: os.Getenv("HTTP_ADDR"), Handler: a.routes(), ReadTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16384}
	var workers sync.WaitGroup
	mailer, e := mailConfig(dev)
	if e != nil {
		return e
	}
	workers.Add(2)
	go func() { defer workers.Done(); a.deliver(ctx, mailer) }()
	go func() { defer workers.Done(); a.reconcile(ctx) }()
	done := make(chan error, 1)
	go func() {
		if dev {
			done <- server.ListenAndServe()
		} else {
			done <- server.ListenAndServeTLS(os.Getenv("HTTP_CERT"), os.Getenv("HTTP_KEY"))
		}
	}()
	select {
	case <-ctx.Done():
	case e = <-done:
		stop()
	}
	cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if server.Shutdown(cleanup) != nil {
		server.Close()
	}
	workers.Wait()
	if errors.Is(e, http.ErrServerClosed) {
		return nil
	}
	return e
}
func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	if run() != nil {
		slog.Error("startup or service failure")
		os.Exit(1)
	}
}
