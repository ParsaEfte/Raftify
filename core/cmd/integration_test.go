//go:build integration

package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	pb "CoreBasedGoLang/wire"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Each directed link can be severed while the process and Core remain reachable.
type link struct {
	sync.Mutex
	from, to string
	blocked  bool
	active   map[net.Conn]bool
}

func (l *link) set(block bool) {
	l.Lock()
	defer l.Unlock()
	l.blocked = block
	if block {
		for c := range l.active {
			c.Close()
		}
	}
}
func (l *link) forward(c net.Conn, dest string) {
	defer c.Close()
	l.Lock()
	if l.blocked {
		l.Unlock()
		return
	}
	l.active[c] = true
	l.Unlock()
	defer func() { l.Lock(); delete(l.active, c); l.Unlock() }()
	remote, e := net.DialTimeout("tcp", dest, time.Second)
	if e != nil {
		return
	}
	defer remote.Close()
	go func() { io.Copy(c, remote); c.Close() }()
	io.Copy(remote, c)
}
func listen(t *testing.T) net.Listener {
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	return l
}
func free(t *testing.T) string { l := listen(t); defer l.Close(); return l.Addr().String() }

type rig struct {
	t           *testing.T
	root, peers string
	c           *cluster
	env         map[string][]string
	nodes       map[string]*exec.Cmd
	links       []*link
	leaders     map[int64]string
}

func newRig(t *testing.T, n int) *rig {
	r := &rig{t: t, root: t.TempDir(), nodes: map[string]*exec.Cmd{}, env: map[string][]string{}, leaders: map[int64]string{}}
	ids := []string{}
	addr := map[string]string{}
	var peers []string
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("n%d", i)
		ids = append(ids, id)
		addr[id] = free(t)
		peers = append(peers, id+"="+addr[id])
	}
	r.peers = strings.Join(peers, ",")
	tls := filepath.Join(r.root, "tls")
	args := append([]string{tls}, ids...)
	if out, e := exec.Command("../../scripts/dev-certs.sh", args...).CombinedOutput(); e != nil {
		t.Fatal(e, string(out))
	}
	c, e := connect(r.peers, "test", tls+"/core")
	if e != nil {
		t.Fatal(e)
	}
	r.c = c
	t.Cleanup(func() {
		c.close()
		for id := range r.nodes {
			r.kill(id)
		}
		if t.Failed() {
			for _, id := range ids {
				b, _ := os.ReadFile(r.root + "/" + id + ".log")
				t.Log(string(b[max(0, len(b)-1100):]))
			}
		}
	})
	for _, id := range ids {
		list := []string{}
		for _, peer := range ids {
			target := addr[peer]
			if id != peer {
				l := listen(t)
				gate := &link{from: id, to: peer, active: map[net.Conn]bool{}}
				r.links = append(r.links, gate)
				t.Cleanup(func() { l.Close(); gate.set(true) })
				go func() {
					for {
						c, e := l.Accept()
						if e != nil {
							return
						}
						go gate.forward(c, addr[peer])
					}
				}()
				target = l.Addr().String()
			}
			list = append(list, peer+"="+target)
		}
		_, p, _ := net.SplitHostPort(free(t))
		r.env[id] = append(os.Environ(), "NODE_ID="+id, "PEERS="+strings.Join(list, ","), "CLUSTER_ID=test", "METRICS_PORT="+p,
			"DATA_DIR="+r.root+"/"+id, "BOOTSTRAP=true", "TLS_DIR="+tls+"/"+id)
		r.start(id)
	}
	return r
}
func (r *rig) start(id string) {
	log, e := os.OpenFile(r.root+"/"+id+".log", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if e != nil {
		r.t.Fatal(e)
	}
	defer log.Close()
	p := exec.Command("java", "-XX:ActiveProcessorCount=2", "-Xmx160m", "-jar", "../../Node/target/service-node.jar")
	p.Env = r.env[id]
	p.Stdout = log
	p.Stderr = log
	if e = p.Start(); e != nil {
		r.t.Fatal(e)
	}
	r.nodes[id] = p
}
func (r *rig) kill(id string) {
	p := r.nodes[id]
	p.Process.Kill()
	p.Wait()
	delete(r.nodes, id)
}
func (r *rig) partition(id string, block bool) {
	for _, l := range r.links {
		if l.from == id || l.to == id {
			l.set(block)
		}
	}
}
func until(t *testing.T, condition func() bool) {
	t.Helper()
	limit := time.Now().Add(35 * time.Second)
	for time.Now().Before(limit) {
		if condition() {
			return
		}
		select {
		case <-time.After(100 * time.Millisecond):
		case <-t.Context().Done():
			t.Fatal("canceled")
		}
	}
	t.Fatal("condition timeout")
}
func (r *rig) status(id string) *pb.Diagnostics {
	ctx, cancel := context.WithTimeout(r.c.context(r.t.Context()), 500*time.Millisecond)
	defer cancel()
	s, e := r.c.clients[id].Status(ctx, &pb.Empty{})
	if e != nil {
		return nil
	}
	if s.Role == "LEADER" {
		if old := r.leaders[s.Term]; old != "" && old != id {
			r.t.Fatal("two leaders in term", s.Term)
		}
		r.leaders[s.Term] = id
	}
	return s
}
func (r *rig) leader(exclude string) string {
	var found string
	until(r.t, func() bool {
		for _, id := range r.c.ids {
			if id == exclude {
				continue
			}
			if s := r.status(id); s != nil && s.Role == "LEADER" && s.Ready {
				found = id
				return true
			}
		}
		return false
	})
	r.t.Log("leader", found)
	return found
}
func (r *rig) converge() {
	until(r.t, func() bool {
		var first *pb.Diagnostics
		for _, id := range r.c.ids {
			s := r.status(id)
			if s == nil || !s.Ready || s.Applied != s.Commit || s.Last != s.Commit {
				return false
			}
			if first == nil {
				first = s
			}
			if first.Leader != s.Leader || first.Term != s.Term || !bytes.Equal(first.StateHash, s.StateHash) {
				return false
			}
		}
		return true
	})
}
func (r *rig) write(id string) {
	ctx, cancel := context.WithTimeout(r.t.Context(), 10*time.Second)
	defer cancel()
	s, e := r.c.submit(ctx, &pb.Request{JobId: id, Action: pb.Action_ENQUEUE})
	if e != nil || s.Code != pb.Code_COMMITTED || s.Job.Id != id {
		r.t.Fatal("commit", s, e)
	}
}
func TestClusters(t *testing.T) {
	for _, size := range []int{1, 3, 4, 5} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			r := newRig(t, size)
			r.converge()
			leader := r.leader("")
			ctx, cancel := context.WithTimeout(r.c.context(t.Context()), 3*time.Second)
			defer cancel()
			_, e := r.c.clients[leader].RequestVote(ctx, &pb.Vote{CandidateId: leader, Term: 999})
			if status.Code(e) != codes.PermissionDenied {
				t.Fatal("Core must not vote", e)
			}
			_, e = r.c.clients[leader].Submit(ctx, &pb.Request{Action: pb.Action_ENQUEUE, JobId: "invalid"})
			if status.Code(e) != codes.InvalidArgument {
				t.Fatal("bad job", e)
			}
			id := randomID()
			r.write(id)
			r.converge()
			before := r.status(leader)
			r.kill(leader)
			if size > 1 {
				r.leader(leader)
				r.write(randomID())
			}
			r.start(leader)
			r.converge()
			if after := r.status(leader); after.Term <= before.Term || after.Commit < before.Commit {
				t.Fatal("restart regression")
			}
			if size == 1 {
				return
			}
			leader = r.leader("")
			r.partition(leader, true)
			old := r.status(leader)
			minority := randomID()
			call, stop := context.WithTimeout(r.c.context(t.Context()), 3*time.Second)
			out, e := r.c.clients[leader].Submit(call, &pb.Request{Action: pb.Action_ENQUEUE, JobId: minority})
			stop()
			if e != nil || out.Code != pb.Code_UNAVAILABLE {
				t.Fatal("minority", out, e)
			}
			if s := r.status(leader); s.Commit != old.Commit || s.Last <= s.Commit {
				t.Fatal("expected isolated suffix")
			}
			r.leader(leader)
			r.write(randomID())
			r.partition(leader, false)
			r.converge()
			out, e = r.c.submit(t.Context(), &pb.Request{Action: pb.Action_QUERY, JobId: minority})
			if e != nil || out.Code != pb.Code_REJECTED {
				t.Fatal("conflicting command survived", out, e)
			}
			if size == 3 {
				active := r.leader("")
				ids := append([]string{}, r.c.ids...)
				sort.Strings(ids)
				lag := ids[0]
				if lag == active {
					lag = ids[1]
				}
				r.kill(lag)
				for range 36 {
					r.write(randomID())
				}
				r.start(lag)
				r.converge()
				if r.status(lag).Snapshot < 32 {
					t.Fatal("expected snapshot recovery")
				}
			}
			r.converge()
		})
	}
}
