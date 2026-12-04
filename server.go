package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	_ "modernc.org/sqlite"
)

type snapshot struct {
	playback
	HasLease bool     `json:"hasLease"`
	Devices  []device `json:"devices"`
}

type message struct {
	Type      string      `json:"type"`
	RequestID string      `json:"requestId,omitempty"`
	State     *snapshot   `json:"state,omitempty"`
	Lease     *leaseGrant `json:"lease,omitempty"`
	Code      string      `json:"code,omitempty"`
}

type connection struct {
	identity
	id      string
	socket  *websocket.Conn
	updates chan message
	replies chan message
}

type room struct {
	peers map[string]*connection
	state accountState
}

type server struct {
	db           *sql.DB
	auth         *auth
	mu           sync.Mutex
	rooms        map[string]*room
	deadlines    map[string]time.Time
	startupFence time.Time
}

func openDatabase(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`PRAGMA journal_mode = WAL;
		CREATE TABLE IF NOT EXISTS account_playback (
			account TEXT PRIMARY KEY NOT NULL,
			state TEXT NOT NULL
		) STRICT;`); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func newServer(db *sql.DB, authentication *auth) *server {
	return &server{
		db: db, auth: authentication, rooms: make(map[string]*room),
		deadlines: make(map[string]time.Time), startupFence: time.Now().Add(serverLease),
	}
}

func (s *server) routes(base string) http.Handler {
	router := http.NewServeMux()
	router.HandleFunc("GET "+base+"/v1/health", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	router.HandleFunc("POST "+base+"/v1/session", s.auth.session)
	router.HandleFunc("GET "+base+"/v1/ws", s.websocket)
	return router
}

func (s *server) websocket(w http.ResponseWriter, r *http.Request) {
	authHeader, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
	if !strings.EqualFold(authHeader, "Bearer") || token == "" {
		w.Header().Set("WWW-Authenticate", "Bearer")
		http.Error(w, "session ticket required", http.StatusUnauthorized)
		return
	}
	user, ok := s.auth.consume(token)
	if !ok {
		w.Header().Set("WWW-Authenticate", "Bearer")
		http.Error(w, "invalid session ticket", http.StatusUnauthorized)
		return
	}
	socket, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	defer socket.CloseNow()
	socket.SetReadLimit(512 << 10)

	peer := &connection{
		identity: user, id: rand.Text(), socket: socket,
		updates: make(chan message, 1), replies: make(chan message, 8),
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	if err := s.join(ctx, peer); err != nil {
		slog.Error("join playback session", "error", err)
		socket.Close(websocket.StatusInternalError, "playback unavailable")
		return
	}
	defer s.leave(peer)
	go peer.write(ctx, cancel)

	expires := time.Now().Add(sessionTTL)
	for {
		readContext, stopRead := context.WithDeadline(ctx, expires)
		var input command
		err := wsjson.Read(readContext, socket, &input)
		stopRead()
		if err != nil || !time.Now().Before(expires) {
			return
		}
		reply := message{Type: "ack", RequestID: input.RequestID}
		switch {
		case input.RequestID == "" || len(input.RequestID) > 80:
			reply.RequestID, reply.Code = "", "invalid_request_id"
		case input.Type == "refresh":
			user, ok := s.auth.consume(input.Ticket)
			if ok && user.account == peer.account && user.device.ID == peer.device.ID {
				expires = time.Now().Add(sessionTTL)
			} else {
				reply.Code = "invalid_ticket"
			}
		default:
			reply.Lease, reply.Code, err = s.execute(ctx, peer, input)
			if err != nil {
				slog.Error("update playback", "error", err)
				reply.Code = "playback_unavailable"
			}
		}
		select {
		case peer.replies <- reply:
		case <-ctx.Done():
			return
		}
	}
}

func (p *connection) write(ctx context.Context, cancel context.CancelFunc) {
	defer cancel()
	ticker := time.NewTicker(20 * time.Second)
	defer ticker.Stop()
	for {
		var outbound message
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			pingContext, stopPing := context.WithTimeout(ctx, 5*time.Second)
			err := p.socket.Ping(pingContext)
			stopPing()
			if err != nil {
				return
			}
			continue
		case outbound = <-p.replies:
		case outbound = <-p.updates:
		}
		writeContext, stopWrite := context.WithTimeout(ctx, 5*time.Second)
		err := wsjson.Write(writeContext, p.socket, outbound)
		stopWrite()
		if err != nil {
			return
		}
	}
}

func (s *server) join(ctx context.Context, peer *connection) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	current := s.rooms[peer.account]
	if current == nil {
		current = &room{peers: make(map[string]*connection)}
	}
	if current.peers[peer.device.ID] == nil && len(current.peers) >= 32 {
		return errors.New("too many connected devices")
	}
	state, _, _, err := s.update(ctx, peer.account, current, nil, nil)
	if err != nil {
		return err
	}
	old := current.peers[peer.device.ID]
	current.peers[peer.device.ID] = peer
	current.state = state
	s.rooms[peer.account] = current
	current.publish()
	if old != nil {
		old.socket.CloseNow()
	}
	return nil
}

func (s *server) leave(peer *connection) {
	s.mu.Lock()
	defer s.mu.Unlock()
	current := s.rooms[peer.account]
	if current == nil || current.peers[peer.device.ID] != peer {
		return
	}
	delete(current.peers, peer.device.ID)
	if len(current.peers) == 0 {
		delete(s.rooms, peer.account)
	} else {
		current.publish()
	}
}

func (s *server) execute(ctx context.Context, peer *connection, input command) (*leaseGrant, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	current := s.rooms[peer.account]
	if current == nil || current.peers[peer.device.ID] != peer {
		return nil, "connection_replaced", nil
	}
	state, grant, code, err := s.update(ctx, peer.account, current, peer, &input)
	if err == nil && state.Revision != current.state.Revision {
		current.state = state
		current.publish()
	}
	return grant, code, err
}

func (r *room) publish() {
	devices := make([]device, 0, len(r.peers))
	for _, peer := range r.peers {
		devices = append(devices, peer.device)
	}
	slices.SortFunc(devices, func(a, b device) int { return strings.Compare(a.ID, b.ID) })
	update := message{Type: "state", State: &snapshot{r.state.playback, r.state.Holder != "", devices}}
	for _, peer := range r.peers {
		// Each snapshot contains all state, so a slow reader only needs the latest one.
		select {
		case <-peer.updates:
		default:
		}
		peer.updates <- update
	}
}

func (s *server) deadline(account string) time.Time {
	if deadline, ok := s.deadlines[account]; ok {
		return deadline
	}
	return s.startupFence
}

// update runs under the room mutex. The holder is durable before a lease is sent.
// After restart, a persisted holder is fenced for a full lease interval.
func (s *server) update(ctx context.Context, account string, current *room, peer *connection, input *command) (accountState, *leaseGrant, string, error) {
	now := time.Now()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return accountState{}, nil, "", err
	}
	defer tx.Rollback()

	state := accountState{playback: playback{Queue: []string{}}}
	var raw []byte
	err = tx.QueryRowContext(ctx, "SELECT state FROM account_playback WHERE account = ?", account).Scan(&raw)
	switch {
	case err == nil:
		if err := json.Unmarshal(raw, &state); err != nil {
			return state, nil, "", err
		}
	case !errors.Is(err, sql.ErrNoRows):
		return state, nil, "", err
	}
	revision := state.Revision
	if state.Holder != "" && !now.Before(s.deadline(account)) {
		state.release()
	}
	var grant *leaseGrant
	var code string
	if input != nil {
		grant, code = state.apply(peer, current.peers, *input)
	}
	if state.Revision != revision {
		raw, err := json.Marshal(state)
		if err != nil {
			return state, nil, "", err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO account_playback(account, state) VALUES(?, ?)
			ON CONFLICT(account) DO UPDATE SET state = excluded.state`, account, string(raw)); err != nil {
			return state, nil, "", err
		}
	}
	if err := tx.Commit(); err != nil {
		return state, nil, "", err
	}

	if grant != nil {
		s.deadlines[account] = now.Add(serverLease)
	} else if state.Holder == "" {
		delete(s.deadlines, account)
	}
	return state, grant, code, nil
}

func (s *server) sweep(ctx context.Context) {
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.expireLeases(ctx, time.Now())
		}
	}
}

func (s *server) expireLeases(ctx context.Context, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for account, current := range s.rooms {
		if current.state.Holder == "" || now.Before(s.deadline(account)) {
			continue
		}
		state, _, _, err := s.update(ctx, account, current, nil, nil)
		if err != nil {
			if ctx.Err() == nil {
				slog.Error("expire playback lease", "error", err)
			}
			continue
		}
		current.state = state
		current.publish()
	}
	for account, deadline := range s.deadlines {
		if s.rooms[account] == nil && !now.Before(deadline) {
			delete(s.deadlines, account)
		}
	}
}
