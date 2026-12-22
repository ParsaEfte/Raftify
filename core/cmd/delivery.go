package main

import (
	"context"
	"crypto/tls"
	"database/sql"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/smtp"
	"net/textproto"
	"os"
	"strconv"
	"time"

	pb "CoreBasedGoLang/wire"
)

type mailer struct {
	addr, from, user, password string
	mock                       bool
}

func mailConfig(dev bool) (mailer, error) {
	m := mailer{os.Getenv("SMTP_ADDR"), os.Getenv("SMTP_FROM"), os.Getenv("SMTP_USER"), secret("SMTP_PASSWORD_FILE"), dev && os.Getenv("MOCK_SMTP") == "true"}
	host, p, e := net.SplitHostPort(m.addr)
	port, _ := strconv.Atoi(p)
	if e != nil || host == "" || port < 1 || port > 65535 || !validEmail(m.from) || (m.user == "") != (m.password == "") || m.mock && m.user != "" {
		return m, invalid
	}
	return m, nil
}

func (m mailer) send(ctx context.Context, id string, msg message, authorize func() bool) error {
	if !validEmail(msg.Email) || !jobID.MatchString(id) {
		return invalid
	}
	host, _, _ := net.SplitHostPort(m.addr)
	conn, e := (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, "tcp", m.addr)
	if e != nil {
		return e
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	if e = conn.SetDeadline(time.Now().Add(15 * time.Second)); e != nil {
		return e
	}
	c, e := smtp.NewClient(conn, host)
	if e != nil {
		return e
	}
	defer c.Close()
	if !m.mock {
		if e = c.StartTLS(&tls.Config{ServerName: host, MinVersion: tls.VersionTLS12}); e != nil {
			return e
		}
		if m.user != "" {
			if e = c.Auth(smtp.PlainAuth("", m.user, m.password, host)); e != nil {
				return e
			}
		}
	}
	if !authorize() {
		return unavailable
	}
	if e = c.Mail(m.from); e != nil {
		return e
	}
	if e = c.Rcpt(msg.Email); e != nil {
		return e
	}
	if !authorize() {
		return unavailable
	}
	w, e := c.Data()
	if e != nil {
		return e
	}
	header := fmt.Sprintf("From: %s\r\nTo: %s\r\nDate: %s\r\nSubject: Raftify message\r\nMessage-ID: <%s@raftify.invalid>\r\nMIME-Version: 1.0\r\nContent-Type: text/plain; charset=UTF-8\r\nContent-Transfer-Encoding: base64\r\n\r\n", m.from, msg.Email, time.Now().Format(time.RFC1123Z), id)
	if _, e = io.WriteString(w, header); e != nil {
		return e
	}
	encoded := base64.StdEncoding.EncodeToString([]byte(msg.Text))
	for len(encoded) > 0 {
		n := min(76, len(encoded))
		if _, e = io.WriteString(w, encoded[:n]+"\r\n"); e != nil {
			return e
		}
		encoded = encoded[n:]
	}
	// The final reply to DATA is the acceptance boundary, even if QUIT fails.
	return w.Close()
}

func classify(e error) pb.Stage {
	if e == nil {
		return pb.Stage_DELIVERED
	}
	var response *textproto.Error
	if errors.As(e, &response) && response.Code >= 500 && response.Code <= 599 {
		return pb.Stage_FAILED
	}
	return pb.Stage_RETRY_PENDING
}

func (a *api) command(ctx context.Context, action pb.Action, j *pb.Job, result pb.Stage) (*pb.Outcome, error) {
	call, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return a.raft.submit(call, &pb.Request{Action: action, JobId: j.GetId(), Token: j.GetToken(), Result: result, CorrelationId: randomID()})
}

func (a *api) attempt(ctx context.Context, m mailer, j *pb.Job) (pb.Stage, error) {
	tx, e := a.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if e != nil {
		return 0, e
	}
	defer tx.Rollback()
	r := row{id: j.Id}
	var receipt string
	var token int64
	e = tx.QueryRowContext(ctx, "SELECT version,idem,payload,receipt,last_token FROM raftify_jobs WHERE id=? FOR UPDATE", j.Id).
		Scan(&r.version, &r.idem, &r.payload, &receipt, &token)
	if e != nil {
		return 0, e
	}
	if receipt == "DELIVERED" {
		return pb.Stage_DELIVERED, nil
	}
	if receipt == "FAILED" {
		return pb.Stage_FAILED, nil
	}
	if token >= j.Token {
		return 0, unavailable
	}
	msg, e := a.vault.open(r)
	if e != nil {
		return 0, e
	}
	e = m.send(ctx, j.Id, msg, func() bool {
		res, e := a.command(ctx, pb.Action_FENCE, j, pb.Stage_UNKNOWN)
		return e == nil && res.Code == pb.Code_COMMITTED && res.Term == j.Epoch && res.GetJob().GetToken() == j.Token
	})
	if errors.Is(e, unavailable) {
		return 0, e
	}
	stage := classify(e)
	if stage == pb.Stage_DELIVERED {
		a.sent.Add(1)
	} else {
		a.failed.Add(1)
	}
	if stage == pb.Stage_RETRY_PENDING && j.Attempts >= 6 {
		stage = pb.Stage_FAILED
	}
	_, e = tx.ExecContext(ctx, "UPDATE raftify_jobs SET receipt=?,last_token=? WHERE id=?", stage.String(), j.Token, j.Id)
	if e != nil {
		return 0, e
	}
	return stage, tx.Commit()
}

func (a *api) deliver(ctx context.Context, m mailer) {
	ticker := time.NewTicker(350 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		res, e := a.command(ctx, pb.Action_CLAIM, nil, pb.Stage_UNKNOWN)
		if e != nil || res.Code != pb.Code_COMMITTED {
			continue
		}
		job := res.Job
		call, cancel := context.WithTimeout(ctx, 25*time.Second)
		stage, e := a.attempt(call, m, job)
		cancel()
		if e != nil {
			slog.Warn("delivery deferred", "job", job.Id)
			continue
		}
		result, e := a.command(ctx, pb.Action_RESULT, job, stage)
		if e != nil || result.Code != pb.Code_COMMITTED {
			slog.Warn("receipt pending", "job", job.Id)
			continue
		}
		slog.Info("delivery outcome", "job", job.Id, "stage", result.Job.Stage.String())
	}
}
