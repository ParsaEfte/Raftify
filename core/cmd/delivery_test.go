package main

import (
	pb "CoreBasedGoLang/wire"
	"bufio"
	"context"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"net/mail"
	"net/textproto"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Mock the SMTP wire, including the ambiguous final response after DATA.
type mailbox struct {
	addr     string
	code     atomic.Int32
	accepted chan *mail.Message
}

func mockSMTP(t *testing.T) *mailbox {
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { l.Close() })
	m := &mailbox{addr: l.Addr().String(), accepted: make(chan *mail.Message, 50)}
	m.code.Store(250)
	go func() {
		for {
			c, e := l.Accept()
			if e != nil {
				return
			}
			go func() {
				defer c.Close()
				c.SetDeadline(time.Now().Add(20 * time.Second))
				in := textproto.NewReader(bufio.NewReader(c))
				fmt.Fprint(c, "220 mock\r\n")
				for {
					line, e := in.ReadLine()
					if e != nil {
						return
					}
					if line == "DATA" {
						fmt.Fprint(c, "354 continue\r\n")
						msg, e := mail.ReadMessage(in.DotReader())
						if e != nil {
							return
						}
						b, _ := io.ReadAll(msg.Body)
						msg.Body = strings.NewReader(string(b))
						code := m.code.Load()
						if code == 250 || code == 0 {
							m.accepted <- msg
						}
						if code > 0 {
							fmt.Fprintf(c, "%d done\r\n", code)
						}
						return
					}
					fmt.Fprint(c, "250 mock\r\n")
				}
			}()
		}
	}()
	return m
}
func TestSMTP(t *testing.T) {
	box := mockSMTP(t)
	m := mailer{addr: box.addr, from: "sender@example.org", mock: true}
	id := randomID()
	for _, c := range []struct {
		code  int32
		allow bool
		stage pb.Stage
	}{
		{250, false, pb.Stage_RETRY_PENDING}, {451, true, pb.Stage_RETRY_PENDING}, {550, true, pb.Stage_FAILED}, {0, true, pb.Stage_RETRY_PENDING}, {250, true, pb.Stage_DELIVERED}} {
		box.code.Store(c.code)
		e := m.send(context.Background(), id, message{"a@example.org", "a+=سلام"}, func() bool { return c.allow })
		if classify(e) != c.stage {
			t.Fatal(e)
		}
	}
	if len(box.accepted) != 2 {
		t.Fatal("unexpected submissions")
	}
	for range 2 {
		mail := <-box.accepted
		data, e := io.ReadAll(base64.NewDecoder(base64.StdEncoding, mail.Body))
		if e != nil || string(data) != "a+=سلام" || mail.Header.Get("Message-ID") != "<"+id+"@raftify.invalid>" {
			t.Fatal("message mismatch")
		}
	}
	m.mock = false
	if m.send(context.Background(), id, message{"a@example.org", "hello"}, func() bool { return true }) == nil {
		t.Fatal("plaintext downgrade")
	}
}
