package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	pb "CoreBasedGoLang/wire"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

var name = regexp.MustCompile("^[a-z][a-z0-9-]{0,62}$")
var unavailable = errors.New("consensus unavailable")

type cluster struct {
	ids     []string
	clients map[string]pb.ConsensusClient
	conns   []*grpc.ClientConn
	config  string
	hint    atomic.Value
}

func connect(peers, group, dir string) (*cluster, error) {
	cert, err := tls.LoadX509KeyPair(filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem"))
	if err != nil {
		return nil, err
	}
	ca, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) || !name.MatchString(group) || group == "core" {
		return nil, errors.New("bad CA or cluster")
	}
	c := &cluster{clients: map[string]pb.ConsensusClient{}}
	addresses := map[string]bool{}
	for _, item := range strings.Split(peers, ",") {
		id, addr, _ := strings.Cut(item, "=")
		host, p, e := net.SplitHostPort(addr)
		port, _ := strconv.Atoi(p)
		if e != nil || host == "" || port < 1 || port > 65535 || !name.MatchString(id) || id == "core" || addresses[addr] || c.clients[id] != nil || len(c.ids) >= 20 {
			c.close()
			return nil, errors.New("bad peer")
		}
		addresses[addr] = true
		cfg := &tls.Config{ServerName: id, RootCAs: roots, Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS13}
		conn, e := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(credentials.NewTLS(cfg)), grpc.WithAuthority(id))
		if e != nil {
			c.close()
			return nil, e
		}
		c.conns = append(c.conns, conn)
		c.ids = append(c.ids, id)
		c.clients[id] = pb.NewConsensusClient(conn)
	}
	sort.Strings(c.ids)
	c.config = group + "/" + strings.Join(c.ids, ",")
	return c, nil
}
func (c *cluster) close() {
	for _, conn := range c.conns {
		conn.Close()
	}
}
func (c *cluster) context(ctx context.Context) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "raft-config", c.config)
}
func (c *cluster) status(ctx context.Context) error {
	var result error
	for _, id := range c.ids {
		call, cancel := context.WithTimeout(c.context(ctx), time.Second)
		s, e := c.clients[id].Status(call, &pb.Empty{})
		cancel()
		if e != nil {
			fmt.Println(id, "unreachable")
			result = unavailable
			continue
		}
		fmt.Printf("%s %s term=%d leader=%s last=%d commit=%d applied=%d snapshot=%d ready=%t\n", id, s.Role, s.Term, s.Leader, s.Last, s.Commit, s.Applied, s.Snapshot, s.Ready)
	}
	return result
}
func (c *cluster) submit(ctx context.Context, req *pb.Request) (*pb.Outcome, error) {
	id, _ := c.hint.Load().(string)
	offset := rand.IntN(len(c.ids))
	tried := map[string]bool{}
	for i := 0; i < 2*len(c.ids)+3; i++ {
		if len(tried) == len(c.ids) {
			clear(tried)
		}
		for c.clients[id] == nil || tried[id] {
			id = c.ids[offset%len(c.ids)]
			offset++
		}
		tried[id] = true
		call, cancel := context.WithTimeout(c.context(ctx), 1600*time.Millisecond)
		res, e := c.clients[id].Submit(call, req)
		cancel()
		if e == nil {
			switch res.Code {
			case pb.Code_COMMITTED, pb.Code_EMPTY, pb.Code_REJECTED:
				c.hint.Store(id)
				return res, nil
			case pb.Code_NOT_LEADER:
				id = res.Leader
			}
		}
		delay := time.Duration(rand.IntN(20<<min(i, 4))+10) * time.Millisecond
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(delay):
		}
	}
	return nil, unavailable
}
