//go:build integration

package main

import (
	pb "CoreBasedGoLang/wire"
	"bytes"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"sync"
	"syscall"
	"testing"
	"time"
)

func TestWorkflow(t *testing.T) {
	root := os.Getenv("RAFTIFY_TEST_ROOT")
	if root == "" {
		t.Skip("use scripts/test-system.sh with an isolated MySQL instance")
	}
	r := newRig(t, 3)
	r.converge()
	box := mockSMTP(t)
	addr := free(t)
	token := randomID()
	dsn := "root@unix(" + root + "/sql.sock)/raftify"
	for file, value := range map[string]string{"dsn": dsn, "keys": fmt.Sprintf(`{"v1":"%s%s"}`, randomID(), randomID()), "token": token} {
		if e := os.WriteFile(root+"/"+file, []byte(value), 0600); e != nil {
			t.Fatal(e)
		}
	}
	db, e := sql.Open("mysql", dsn)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	var core *exec.Cmd
	start := func() {
		core = exec.Command(root + "/core")
		core.Env = append(os.Environ(), "CLUSTER_ID=test", "PEERS="+r.peers, "TLS_DIR="+r.root+"/tls/core",
			"KEY_VERSION=v1", "KEY_FILE="+root+"/keys", "TOKEN_FILE="+root+"/token", "DSN_FILE="+root+"/dsn", "HTTP_ADDR="+addr,
			"DEVELOPMENT=true", "MOCK_SMTP=true", "SMTP_FROM=test@example.org", "SMTP_ADDR="+box.addr)
		core.Stderr = os.Stderr
		if e := core.Start(); e != nil {
			t.Fatal(e)
		}
		until(t, func() bool {
			res, e := http.Get("http://" + addr + "/live")
			if e != nil {
				return false
			}
			res.Body.Close()
			return res.StatusCode == 200
		})
	}
	start()
	t.Cleanup(func() {
		if core.ProcessState == nil {
			core.Process.Kill()
			core.Wait()
		}
	})
	type response struct {
		JobID, Status string
		Code          int
	}
	request := func(method, path, key string, m message) response {
		data, _ := json.Marshal(m)
		req, _ := http.NewRequestWithContext(t.Context(), method, "http://"+addr+path, bytes.NewReader(data))
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Idempotency-Key", key)
		res, e := http.DefaultClient.Do(req)
		if e != nil {
			t.Error(e)
			return response{}
		}
		defer res.Body.Close()
		var result response
		json.NewDecoder(res.Body).Decode(&result)
		result.Code = res.StatusCode
		return result
	}
	post := func(key string, m message) response { return request("POST", "/encrypt", key, m) }
	waitStage := func(id, stage string) {
		until(t, func() bool { return request("GET", "/jobs/"+id, "", message{}).Status == stage })
	}
	box.code.Store(451)
	a, b := message{"one@example.org", "message A +=سلام"}, message{"two@example.org", "message B"}
	var wg sync.WaitGroup
	results := make([]response, 4)
	for i, m := range []message{a, b, a, b} {
		wg.Add(1)
		go func() { defer wg.Done(); results[i] = post(m.Email, m) }()
	}
	wg.Wait()
	for i, res := range results {
		if res.Code != 202 || res.JobID == "" || res.JobID != results[i%2].JobID {
			t.Fatal("duplicate submission", results)
		}
	}
	if results[0].JobID == results[1].JobID || post(a.Email, b).Code != 409 {
		t.Fatal("idempotency conflict")
	}
	until(t, func() bool {
		var n int
		return db.QueryRow("SELECT COUNT(*) FROM raftify_jobs WHERE receipt='RETRY_PENDING'").Scan(&n) == nil && n >= 1
	})
	box.code.Store(250)
	got := map[string]string{}
	for range 2 {
		select {
		case msg := <-box.accepted:
			b, e := io.ReadAll(base64.NewDecoder(base64.StdEncoding, msg.Body))
			if e != nil {
				t.Fatal(e)
			}
			got[msg.Header.Get("To")] = string(b)
		case <-time.After(20 * time.Second):
			t.Fatal("missing mail")
		}
	}
	if got[a.Email] != a.Text || got[b.Email] != b.Text {
		t.Fatal("body and recipient mismatch")
	}
	for _, res := range results[:2] {
		waitStage(res.JobID, "DELIVERED")
	}
	box.code.Store(550)
	permanent := post("permanent", a)
	waitStage(permanent.JobID, "FAILED")
	if _, e = db.Exec("RENAME TABLE raftify_jobs TO offline_jobs"); e != nil {
		t.Fatal(e)
	}
	if res := post("down", a); res.Code != 503 {
		t.Fatal("storage outage", res)
	}
	if _, e = db.Exec("RENAME TABLE offline_jobs TO raftify_jobs"); e != nil {
		t.Fatal(e)
	}
	// Leave an accepted row on disk while no voter can be reached.
	for id := range r.nodes {
		r.kill(id)
	}
	pending := post("ambiguous", a)
	if pending.Code != 503 || pending.Status != "COMMIT_UNKNOWN" {
		t.Fatal("false success", pending)
	}
	core.Process.Kill()
	core.Wait()
	for id := range r.env {
		r.start(id)
	}
	r.converge()
	// Simulate a worker crash after a committed claim, then lose its leader.
	r.write(pending.JobID)
	claim, e := r.c.submit(t.Context(), &pb.Request{Action: pb.Action_CLAIM})
	if e != nil || claim.Code != pb.Code_COMMITTED || claim.Job.Id != pending.JobID {
		t.Fatal("claim failed", e)
	}
	old := r.leader("")
	r.kill(old)
	r.leader(old)
	rejected, e := r.c.submit(t.Context(), &pb.Request{Action: pb.Action_FENCE, JobId: pending.JobID, Token: claim.Job.Token})
	if e != nil || rejected.Code != pb.Code_REJECTED {
		t.Fatal("stale epoch", e)
	}
	r.start(old)
	r.converge()
	box.code.Store(250)
	start()
	until(t, func() bool {
		var submitted bool
		return db.QueryRow("SELECT submitted FROM raftify_jobs WHERE id=?", pending.JobID).Scan(&submitted) == nil && submitted
	})
	select {
	case <-box.accepted:
	case <-time.After(65 * time.Second):
		t.Fatal("lost claim after leader crash")
	}
	waitStage(pending.JobID, "DELIVERED")
	if len(box.accepted) != 0 {
		t.Fatal("reconciliation")
	}
	if e := core.Process.Signal(syscall.SIGTERM); e != nil {
		t.Fatal(e)
	}
	if e := core.Wait(); e != nil {
		t.Fatal("graceful stop", e)
	}
}
