package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	ticketTTL  = time.Minute
	sessionTTL = 30 * time.Minute
)

var errUnauthorized = errors.New("invalid Navidrome credentials")

type device struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type login struct {
	Username string `json:"username"`
	Password string `json:"password"`
	Device   device `json:"device"`
}

type identity struct {
	account string
	device  device
}

type ticket struct {
	identity
	expires time.Time
}

type auth struct {
	upstream *url.URL
	http     *http.Client
	mu       sync.Mutex
	tickets  map[string]ticket
}

func newAuth(upstream *url.URL) *auth {
	return &auth{
		upstream: upstream,
		http: &http.Client{
			Timeout:       5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		tickets: make(map[string]ticket),
	}
}

func (a *auth) verify(ctx context.Context, input login) (string, error) {
	form := url.Values{
		"u": {input.Username}, "username": {input.Username},
		"p": {"enc:" + hex.EncodeToString([]byte(input.Password))},
		"v": {"1.16.1"}, "c": {"NavidromeConnect"}, "f": {"json"},
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost,
		a.upstream.JoinPath("rest", "getUser.view").String(), strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	response, err := a.http.Do(request)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	if response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden {
		return "", errUnauthorized
	}
	if response.StatusCode != http.StatusOK {
		return "", errors.New("unexpected Navidrome HTTP status")
	}
	var payload struct {
		Response struct {
			Status string `json:"status"`
			User   struct {
				Username string `json:"username"`
			} `json:"user"`
			Error struct {
				Code int `json:"code"`
			} `json:"error"`
		} `json:"subsonic-response"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 64<<10)).Decode(&payload); err != nil {
		return "", err
	}
	switch payload.Response.Error.Code {
	case 40, 41, 44, 50:
		return "", errUnauthorized
	}
	if payload.Response.Status != "ok" || payload.Response.User.Username == "" {
		return "", errors.New("Navidrome did not return an authenticated user")
	}
	return payload.Response.User.Username, nil
}

func (a *auth) session(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	var input login
	r.Body = http.MaxBytesReader(w, r.Body, 8<<10)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&input); err != nil || decoder.Decode(new(any)) != io.EOF {
		http.Error(w, "invalid session request", http.StatusBadRequest)
		return
	}
	input.Username = strings.TrimSpace(input.Username)
	input.Device.Name = strings.TrimSpace(input.Device.Name)
	if input.Username == "" || input.Password == "" || !validDeviceID(input.Device.ID) ||
		input.Device.Name == "" || len(input.Device.Name) > 100 {
		http.Error(w, "invalid account or device", http.StatusBadRequest)
		return
	}
	account, err := a.verify(r.Context(), input)
	if errors.Is(err, errUnauthorized) {
		http.Error(w, "invalid Navidrome credentials", http.StatusUnauthorized)
		return
	}
	if err != nil {
		http.Error(w, "Navidrome authentication unavailable", http.StatusBadGateway)
		return
	}

	now := time.Now()
	a.mu.Lock()
	for key, entry := range a.tickets {
		if !now.Before(entry.expires) {
			delete(a.tickets, key)
		}
	}
	if len(a.tickets) >= 1024 {
		a.mu.Unlock()
		http.Error(w, "too many outstanding sessions", http.StatusServiceUnavailable)
		return
	}
	token := rand.Text()
	a.tickets[token] = ticket{identity{account, input.Device}, now.Add(ticketTTL)}
	a.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{
		"ticket": token, "ticketExpiresInSeconds": int(ticketTTL.Seconds()),
		"sessionExpiresInSeconds": int(sessionTTL.Seconds()),
	})
}

func (a *auth) consume(token string) (identity, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	entry, exists := a.tickets[token]
	delete(a.tickets, token)
	return entry.identity, exists && time.Now().Before(entry.expires)
}

func validDeviceID(id string) bool {
	if len(id) == 0 || len(id) > 80 {
		return false
	}
	for _, c := range id {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}
