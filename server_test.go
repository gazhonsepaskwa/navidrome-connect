package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func navidromeFixture(t *testing.T) *auth {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/music/rest/getUser.view" ||
			r.URL.RawQuery != "" || r.ParseForm() != nil ||
			r.Form.Get("u") != r.Form.Get("username") || r.Form.Get("f") != "json" {
			http.Error(w, "bad Subsonic request", http.StatusBadRequest)
			return
		}
		if r.Form.Get("p") != "enc:"+hex.EncodeToString([]byte("test password")) {
			fmt.Fprint(w, `{"subsonic-response":{"status":"failed","error":{"code":40}}}`)
			return
		}
		fmt.Fprintf(w, `{"subsonic-response":{"status":"ok","user":{"username":%q}}}`, strings.ToLower(r.Form.Get("u")))
	}))
	t.Cleanup(upstream.Close)
	base, err := url.Parse(upstream.URL + "/music")
	if err != nil {
		t.Fatal(err)
	}
	return newAuth(base)
}

func startTestServer(t *testing.T, path string, authentication *auth, recovery time.Duration) (*server, *httptest.Server) {
	t.Helper()
	db, err := openDatabase(path)
	if err != nil {
		t.Fatal(err)
	}
	s := newServer(db, authentication)
	if recovery > 0 {
		s.startupFence = time.Now().Add(recovery)
	}
	ctx, cancel := context.WithCancel(context.Background())
	swept := make(chan struct{})
	go func() {
		defer close(swept)
		s.sweep(ctx)
	}()
	httpServer := httptest.NewServer(s.routes("/music/connect"))
	t.Cleanup(func() {
		httpServer.Close()
		cancel()
		<-swept
		db.Close()
	})
	return s, httpServer
}

const testBase = "/music/connect/v1/"

func requestTicket(t *testing.T, base, user, password, id string, status int) string {
	t.Helper()
	body, err := json.Marshal(login{user, password, device{id, "Phone " + id}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := http.Post(base+testBase+"session", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != status {
		t.Fatalf("session request = %d, want %d", res.StatusCode, status)
	}
	if status != http.StatusOK {
		return ""
	}
	var result struct{ Ticket string }
	if err := json.NewDecoder(res.Body).Decode(&result); err != nil || result.Ticket == "" {
		t.Fatalf("missing ticket: %v", err)
	}
	return result.Ticket
}

func dial(t *testing.T, base, ticket string, status int) *websocket.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	socket, response, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(base, "http")+testBase+"ws",
		&websocket.DialOptions{HTTPHeader: http.Header{"Authorization": {"Bearer " + ticket}}})
	if response == nil || response.StatusCode != status || (status == http.StatusSwitchingProtocols && err != nil) {
		t.Fatalf("websocket response = %v, error = %v, want status %d", response, err, status)
	}
	if socket != nil {
		t.Cleanup(func() { socket.CloseNow() })
	}
	return socket
}

type testDevice struct {
	socket *websocket.Conn
	state  *snapshot
}

func connectDevice(t *testing.T, base, user, id string) *testDevice {
	t.Helper()
	token := requestTicket(t, base, user, "test password", id, http.StatusOK)
	return &testDevice{socket: dial(t, base, token, http.StatusSwitchingProtocols)}
}

func (d *testDevice) send(t *testing.T, c command) message {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	c.RequestID = "request"
	if err := wsjson.Write(ctx, d.socket, c); err != nil {
		t.Fatal(err)
	}
	return d.ack(t, c.RequestID)
}

func (d *testDevice) ack(t *testing.T, id string) message {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	for {
		reply := d.read(t, ctx)
		if reply.Type == "ack" {
			if reply.RequestID != id {
				t.Fatalf("ack = %q, want %q", reply.RequestID, id)
			}
			return reply
		}
	}
}

func (d *testDevice) waitState(t *testing.T, limit time.Duration, matches func(*snapshot) bool) *snapshot {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	for d.state == nil || !matches(d.state) {
		d.read(t, ctx)
	}
	return d.state
}

func (d *testDevice) read(t *testing.T, ctx context.Context) message {
	t.Helper()
	var result message
	if err := wsjson.Read(ctx, d.socket, &result); err != nil {
		t.Fatalf("read WebSocket: %v (last state: %+v)", err, d.state)
	}
	if result.State != nil {
		d.state = result.State
	}
	return result
}

func requireCode(t *testing.T, reply message, want string) {
	t.Helper()
	if reply.Code != want {
		t.Fatalf("reply = %+v, want code %q", reply, want)
	}
}

func requireLease(t *testing.T, reply message) *leaseGrant {
	t.Helper()
	requireCode(t, reply, "")
	if reply.Lease == nil || reply.Lease.ID == "" || reply.Lease.ValidForMS != clientLease.Milliseconds() {
		t.Fatalf("missing or invalid lease: %+v", reply)
	}
	return reply.Lease
}

func pointer[T any](value T) *T { return &value }

func TestTransferAndRemoteControl(t *testing.T) {
	_, endpoint := startTestServer(t, filepath.Join(t.TempDir(), "connect.db"), navidromeFixture(t), 0)
	requestTicket(t, endpoint.URL, "Nathan", "wrong", "a", http.StatusUnauthorized)
	token := requestTicket(t, endpoint.URL, "Nathan", "test password", "a", http.StatusOK)
	a := &testDevice{socket: dial(t, endpoint.URL, token, http.StatusSwitchingProtocols)}
	dial(t, endpoint.URL, token, http.StatusUnauthorized)
	b := connectDevice(t, endpoint.URL, "nathan", "b")
	other := connectDevice(t, endpoint.URL, "SomeoneElse", "other")
	a.waitState(t, time.Second, func(s *snapshot) bool { return len(s.Devices) == 2 })
	requireCode(t, other.send(t, command{Type: "select", DeviceID: "a"}), "device_offline")
	other.waitState(t, time.Second, func(s *snapshot) bool { return len(s.Devices) == 1 && len(s.Queue) == 0 })
	refresh := requestTicket(t, endpoint.URL, "SomeoneElse", "test password", "a", http.StatusOK)
	requireCode(t, a.send(t, command{Type: "refresh", Ticket: refresh}), "invalid_ticket")
	refresh = requestTicket(t, endpoint.URL, "nathan", "test password", "a", http.StatusOK)
	requireCode(t, a.send(t, command{Type: "refresh", Ticket: refresh}), "")

	requireCode(t, a.send(t, command{Type: "queue", Queue: pointer([]string{"repeat", "repeat", "third"})}), "")
	requireCode(t, b.send(t, command{Type: "acquire"}), "device_not_selected")
	lease := requireLease(t, a.send(t, command{Type: "acquire"}))
	requireCode(t, b.send(t, command{Type: "pause"}), "")
	paused := a.waitState(t, time.Second, func(s *snapshot) bool { return s.HasLease && !s.Playing })
	requireCode(t, b.send(t, command{Type: "play"}), "")
	requireCode(t, b.send(t, command{Type: "seek", Index: pointer(1), PositionMS: pointer(int64(13000))}), "")
	seek := a.waitState(t, time.Second, func(s *snapshot) bool { return s.Index == 1 && s.PositionMS == 13000 })
	if seek.Timeline <= paused.Timeline {
		t.Fatal("seek must update the timeline")
	}
	requireCode(t, a.send(t, command{Type: "progress", LeaseID: lease.ID, Intent: &paused.Intent,
		Index: pointer(0), PositionMS: pointer(int64(9000))}), "stale_intent")

	requireCode(t, b.send(t, command{Type: "select", DeviceID: "b"}), "")
	a.waitState(t, time.Second, func(s *snapshot) bool { return s.Pending == "b" && s.Selected == "a" })
	requireCode(t, a.send(t, command{Type: "acquire", LeaseID: lease.ID}), "transfer_pending")
	requireCode(t, b.send(t, command{Type: "acquire"}), "transfer_pending")
	requireCode(t, b.send(t, command{Type: "release", LeaseID: lease.ID}), "lease_lost")
	requireCode(t, a.send(t, command{Type: "release", LeaseID: lease.ID, Index: pointer(1),
		PositionMS: pointer(int64(14250)), Intent: &seek.Intent}), "")
	moved := b.waitState(t, time.Second, func(s *snapshot) bool { return s.Selected == "b" && !s.HasLease })
	if !moved.Playing || moved.Index != 1 || moved.PositionMS != 14250 || len(moved.Queue) != 3 {
		t.Fatalf("incomplete handoff: %+v", moved)
	}
	next := requireLease(t, b.send(t, command{Type: "acquire"}))
	if next.ID == lease.ID {
		t.Fatal("new device received the old lease")
	}
	requireCode(t, a.send(t, command{Type: "release", LeaseID: lease.ID}), "lease_lost")
}

func TestSimultaneousStartAndNetworkLoss(t *testing.T) {
	_, endpoint := startTestServer(t, filepath.Join(t.TempDir(), "connect.db"), navidromeFixture(t), 0)
	a := connectDevice(t, endpoint.URL, "nathan", "a")
	b := connectDevice(t, endpoint.URL, "nathan", "b")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	writes := make(chan error, 2)
	for _, d := range []*testDevice{a, b} {
		go func() {
			writes <- wsjson.Write(ctx, d.socket, command{Type: "queue", RequestID: "start", Queue: pointer([]string{"song"})})
		}()
	}
	for range 2 {
		if err := <-writes; err != nil {
			t.Fatal(err)
		}
	}
	requireCode(t, a.ack(t, "start"), "")
	requireCode(t, b.ack(t, "start"), "")
	chosen := a.waitState(t, time.Second, func(s *snapshot) bool { return s.Playing }).Selected
	active, remote, target := a, b, "b"
	if chosen == "b" {
		active, remote, target = b, a, "a"
	}
	lease := requireLease(t, active.send(t, command{Type: "acquire"}))
	state := active.waitState(t, time.Second, func(s *snapshot) bool { return s.HasLease })
	requireCode(t, active.send(t, command{Type: "progress", LeaseID: lease.ID, Intent: &state.Intent,
		Index: pointer(0), PositionMS: pointer(int64(24000))}), "")
	requireCode(t, remote.send(t, command{Type: "acquire"}), "device_not_selected")
	active.socket.CloseNow()
	requireCode(t, remote.send(t, command{Type: "select", DeviceID: target}), "")
	requireCode(t, remote.send(t, command{Type: "acquire"}), "transfer_pending")
	after := remote.waitState(t, serverLease+3*time.Second, func(s *snapshot) bool {
		return s.Selected == target && !s.HasLease
	})
	if after.PositionMS != 24000 || !after.Playing {
		t.Fatalf("lost last progress on timeout: %+v", after)
	}
	requireLease(t, remote.send(t, command{Type: "acquire"}))
}

func TestRestartFencesOldLeaseAndRemembersQueue(t *testing.T) {
	path := filepath.Join(t.TempDir(), "connect.db")
	authentication := navidromeFixture(t)
	t.Run("persist active holder", func(t *testing.T) {
		_, endpoint := startTestServer(t, path, authentication, 0)
		a := connectDevice(t, endpoint.URL, "nathan", "a")
		requireCode(t, a.send(t, command{Type: "queue", Queue: pointer([]string{"song"}),
			PositionMS: pointer(int64(11200))}), "")
		requireLease(t, a.send(t, command{Type: "acquire"}))
	})
	_, endpoint := startTestServer(t, path, authentication, 2*time.Second)
	b := connectDevice(t, endpoint.URL, "nathan", "b")
	b.waitState(t, time.Second, func(s *snapshot) bool { return s.HasLease && s.PositionMS == 11200 })
	requireCode(t, b.send(t, command{Type: "select", DeviceID: "b"}), "")
	requireCode(t, b.send(t, command{Type: "acquire"}), "transfer_pending")
	ready := b.waitState(t, 3*time.Second, func(s *snapshot) bool { return s.Selected == "b" && !s.HasLease })
	if len(ready.Queue) != 1 || ready.Queue[0] != "song" || !ready.Playing {
		t.Fatalf("restart did not preserve playback: %+v", ready)
	}
	requireLease(t, b.send(t, command{Type: "acquire"}))
}
