package main

import (
	pb "CoreBasedGoLang/wire"
	"context"
	"crypto/subtle"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/mail"
	"regexp"
	"strings"
	"sync/atomic"
	"time"
)

type api struct {
	db           *sql.DB
	vault        vault
	raft         *cluster
	token        string
	sent, failed atomic.Uint64
}

func validEmail(s string) bool {
	if len(s) > 254 || strings.ContainsAny(s, "\r\n") || strings.IndexFunc(s, func(r rune) bool { return r < 33 || r > 126 }) >= 0 {
		return false
	}
	a, e := mail.ParseAddress(s)
	return e == nil && a.Address == s && a.Name == ""
}

func (a *api) enqueue(ctx context.Context, id, corr string) (*pb.Job, error) {
	res, e := a.raft.submit(ctx, &pb.Request{JobId: id, Action: pb.Action_ENQUEUE, CorrelationId: corr})
	if e != nil || res.Code != pb.Code_COMMITTED || res.GetJob().GetId() != id {
		return nil, unavailable
	}
	// Marker only accelerates reconciliation. Losing it causes an idempotent resubmission.
	_, e = a.db.ExecContext(ctx, "UPDATE raftify_jobs SET submitted=1 WHERE id=? AND submitted=0", id)
	if e != nil {
		slog.Warn("pending reconciliation", "job", id)
	}
	return res.Job, nil
}
func (a *api) reconcile(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		call, cancel := context.WithTimeout(ctx, 6*time.Second)
		var id string
		e := a.db.QueryRowContext(call, "SELECT id FROM raftify_jobs WHERE submitted=0 ORDER BY created LIMIT 1").Scan(&id)
		if e == nil {
			_, e = a.enqueue(call, id, randomID())
		}
		if e != nil && !errors.Is(e, sql.ErrNoRows) {
			slog.Warn("reconciliation unavailable")
		}
		cancel()
	}
}

var jobID = regexp.MustCompile("^[a-f0-9]{32}$")

func respond(w http.ResponseWriter, status int, id, stage string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(map[string]string{"jobId": id, "status": stage})
}
func (a *api) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /encrypt", func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("Idempotency-Key")
		if len(key) < 1 || len(key) > 200 {
			http.Error(w, "Idempotency-Key required", 400)
			return
		}
		var m message
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 128<<10))
		dec.DisallowUnknownFields()
		if dec.Decode(&m) != nil || dec.Decode(&struct{}{}) != io.EOF || !validEmail(m.Email) || m.Text == "" || len(m.Text) > 65536 {
			http.Error(w, "invalid request", 400)
			return
		}
		id, e := a.vault.accept(r.Context(), a.db, key, m)
		if errors.Is(e, conflict) {
			http.Error(w, "key already used", 409)
			return
		}
		if e != nil {
			http.Error(w, "storage unavailable", 503)
			return
		}
		w.Header().Set("Location", "/jobs/"+id)
		job, e := a.enqueue(r.Context(), id, w.Header().Get("X-Request-ID"))
		if e != nil {
			respond(w, 503, id, "COMMIT_UNKNOWN")
			return
		}
		respond(w, 202, id, job.Stage.String())
	})
	mux.HandleFunc("GET /jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		if !jobID.MatchString(id) {
			http.NotFound(w, r)
			return
		}
		var submitted bool
		e := a.db.QueryRowContext(r.Context(), "SELECT submitted FROM raftify_jobs WHERE id=?", id).Scan(&submitted)
		if errors.Is(e, sql.ErrNoRows) {
			http.NotFound(w, r)
			return
		}
		if e != nil {
			http.Error(w, "storage unavailable", 503)
			return
		}
		res, e := a.raft.submit(r.Context(), &pb.Request{Action: pb.Action_QUERY, JobId: id, CorrelationId: w.Header().Get("X-Request-ID")})
		if e == nil && res.Code == pb.Code_COMMITTED {
			respond(w, 200, id, res.Job.Stage.String())
			return
		}
		if e == nil && !submitted && res.Code == pb.Code_REJECTED {
			respond(w, 200, id, "ACCEPTED")
			return
		}
		respond(w, 503, id, "COMMIT_UNKNOWN")
	})
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, r *http.Request) {
		if a.db.PingContext(r.Context()) != nil {
			http.Error(w, "database unavailable", 503)
			return
		}
		_, e := a.raft.submit(r.Context(), &pb.Request{Action: pb.Action_QUERY, JobId: randomID()})
		if e != nil {
			http.Error(w, "quorum unavailable", 503)
			return
		}
		fmt.Fprintln(w, "ok")
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "raftify_smtp_accepted_total %d\nraftify_delivery_failures_total %d\n", a.sent.Load(), a.failed.Load())
	})
	slots := make(chan struct{}, 32)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/live" {
			fmt.Fprintln(w, "ok")
			return
		}
		if a.token == "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+a.token)) != 1 {
			http.Error(w, "unauthorized", 401)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			http.Error(w, "busy", 429)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 7*time.Second)
		defer cancel()
		corr := randomID()
		w.Header().Set("X-Request-ID", corr)
		slog.Info("request", "correlation", corr, "method", r.Method)
		mux.ServeHTTP(w, r.WithContext(ctx))
	})
}
