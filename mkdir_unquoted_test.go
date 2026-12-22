// Copyright 2026. Use of this source code is governed by a MIT-style
// license that can be found in the LICENSE file.

package goftp

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"
)

// stubDirReplyFTPServer is a minimal FTP server that answers every MKD and
// every PWD with one fixed reply line. It keeps no directories: the tests
// here are about how the client reads the reply.
type stubDirReplyFTPServer struct {
	listener net.Listener
	reply    string
}

func newStubDirReplyFTPServer(t *testing.T, reply string) *stubDirReplyFTPServer {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	s := &stubDirReplyFTPServer{listener: ln, reply: reply}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go s.handleControl(conn)
		}
	}()
	return s
}

func (s *stubDirReplyFTPServer) handleControl(conn net.Conn) {
	defer conn.Close()

	fmt.Fprintf(conn, "220 stub ready\r\n")

	scanner := bufio.NewScanner(conn)
	for scanner.Scan() {
		cmd := strings.ToUpper(strings.SplitN(scanner.Text(), " ", 2)[0])

		switch cmd {
		case "USER":
			fmt.Fprintf(conn, "331 need password\r\n")
		case "PASS":
			fmt.Fprintf(conn, "230 logged in\r\n")
		case "FEAT":
			fmt.Fprintf(conn, "211-Features:\r\n SIZE\r\n211 End\r\n")
		case "MKD", "PWD":
			fmt.Fprintf(conn, "%s\r\n", s.reply)
		case "QUIT":
			fmt.Fprintf(conn, "221 bye\r\n")
			return
		default:
			fmt.Fprintf(conn, "200 ok\r\n")
		}
	}
}

// dialStubDirReply starts a stub that answers MKD and PWD with reply and
// returns a client connected to it.
func dialStubDirReply(t *testing.T, reply string) *Client {
	server := newStubDirReplyFTPServer(t, reply)
	t.Cleanup(func() { server.listener.Close() })

	config := Config{
		User:     "goftp",
		Password: "rocks",
		Timeout:  5 * time.Second,
	}

	c, err := DialConfig(config, server.listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

// A 257 reply means that the directory was created, with or without the
// quoted path that RFC 959 shows.
func TestMkdir257Replies(t *testing.T) {
	tests := []struct {
		name    string
		reply   string
		wantDir string
	}{
		{"quoted path", `257 "Reconeyez/site" created`, "Reconeyez/site"},
		{"quoted path with a quote in it", `257 "dir-with-""" created`, `dir-with-"`},
		{"no quoted path", "257 Directory created successfully", ""},
		{"one stray quote", `257 Directory "created`, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := dialStubDirReply(t, tt.reply)

			dir, err := c.Mkdir("Reconeyez/site")
			if err != nil {
				t.Fatalf("the server answered %q, but Mkdir reports: %v", tt.reply, err)
			}
			if dir != tt.wantDir {
				t.Errorf("Mkdir returned %q, want %q", dir, tt.wantDir)
			}
		})
	}
}

// A refused MKD stays an error and keeps the server's reply code.
func TestMkdirRefusedKeepsReplyCode(t *testing.T) {
	c := dialStubDirReply(t, "550 no such directory")

	_, err := c.Mkdir("Reconeyez/site")
	if err == nil {
		t.Fatal("Mkdir reports success for a 550 reply")
	}
	fe, ok := err.(Error)
	if !ok || fe.Code() != 550 {
		t.Errorf("want an Error with code 550, got %T: %v", err, err)
	}
}

// For PWD the path is the answer, so a 257 without one stays an error.
func TestGetwdNeedsQuotedPath(t *testing.T) {
	c := dialStubDirReply(t, "257 Directory created successfully")

	dir, err := c.Getwd()
	if err == nil {
		t.Fatalf("Getwd returned %q for a reply with no path in it", dir)
	}
}
