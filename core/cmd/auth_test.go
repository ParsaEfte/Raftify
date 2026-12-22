//go:build integration

package main

import (
	pb "CoreBasedGoLang/wire"
	"context"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"math/big"
	"os"
	"testing"
	"time"
)

func TestIdentity(t *testing.T) {
	r := newRig(t, 1)
	r.converge()
	check := func(group, dir string, want codes.Code) {
		c, e := connect(r.peers, group, dir)
		if e != nil {
			t.Fatal(e)
		}
		defer c.close()
		ctx, cancel := context.WithTimeout(c.context(t.Context()), 3*time.Second)
		defer cancel()
		_, e = c.clients["n0"].Submit(ctx, &pb.Request{Action: pb.Action_ENQUEUE, JobId: randomID()})
		if status.Code(e) != want {
			t.Fatalf("expected %s got %v", want, e)
		}
	}
	tls := r.root + "/tls/"
	check("other", tls+"core", codes.PermissionDenied)
	check("test", tls+"n0", codes.PermissionDenied)
	read := func(name string) []byte {
		b, e := os.ReadFile(tls + name)
		if e != nil {
			t.Fatal(e)
		}
		p, _ := pem.Decode(b)
		return p.Bytes
	}
	ca, e := x509.ParseCertificate(read("ca.pem"))
	if e != nil {
		t.Fatal(e)
	}
	key, e := x509.ParsePKCS8PrivateKey(read("ca.key"))
	if e != nil {
		t.Fatal(e)
	}
	client, e := x509.ParseCertificate(read("core/cert.pem"))
	if e != nil {
		t.Fatal(e)
	}
	client.SerialNumber = big.NewInt(101)
	client.NotBefore = time.Now().Add(-2 * time.Hour)
	client.NotAfter = time.Now().Add(-time.Hour)
	der, e := x509.CreateCertificate(rand.Reader, client, ca, client.PublicKey, key)
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(tls+"core/cert.pem", pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); e != nil {
		t.Fatal(e)
	}
	check("test", tls+"core", codes.Unavailable)
	if s := r.status("n0"); s == nil || s.Commit != 1 {
		t.Fatal("unauthorized commit or healthy client lost")
	}
}
