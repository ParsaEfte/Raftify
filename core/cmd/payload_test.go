package main

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"encoding/hex"
	"net/http/httptest"
	"sync"
	"testing"
)

func TestGCM(t *testing.T) {
	b, _ := aes.NewCipher(make([]byte, 16))
	a, _ := cipher.NewGCMWithRandomNonce(b)
	vector, _ := hex.DecodeString("0000000000000000000000000388dace60b6a392f328c2b971b2fe78ab6e47d42cec13bdf53a67b21257bddf")
	p, e := a.Open(nil, nil, vector, nil)
	if e != nil || !bytes.Equal(p, make([]byte, 16)) {
		t.Fatal("NIST AES-GCM vector")
	}
}
func TestConcurrentEnvelope(t *testing.T) {
	v := vault{"test", "v1", map[string][]byte{"v1": make([]byte, 32)}}
	var wg sync.WaitGroup
	for range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m := message{randomID() + "@example.org", randomID() + "+= سلام"}
			r, e := v.seal([]byte("idem"), m)
			if e != nil {
				t.Error(e)
				return
			}
			duplicate, _ := v.seal(r.idem, m)
			got, e := v.open(r)
			if got != m || e != nil || bytes.Equal(r.payload, duplicate.payload) {
				t.Error("round trip")
			}
			duplicate.payload = r.payload
			if _, e = v.open(duplicate); e == nil {
				t.Error("wrong job")
			}
			r.payload[len(r.payload)-1] ^= 1
			if _, e = v.open(r); e == nil {
				t.Error("tag")
			}
		}()
	}
	wg.Wait()
}
func TestAccess(t *testing.T) {
	a := &api{token: randomID()}
	for _, tc := range []struct {
		token string
		code  int
	}{{"", 401}, {a.token, 400}} {
		r := httptest.NewRequest("POST", "/encrypt", nil)
		r.Header.Set("Authorization", "Bearer "+tc.token)
		w := httptest.NewRecorder()
		a.routes().ServeHTTP(w, r)
		if w.Code != tc.code {
			t.Fatal(w.Code)
		}
	}
	if validEmail("a@b\r\nBcc:x@y") {
		t.Fatal("header injection")
	}
}
