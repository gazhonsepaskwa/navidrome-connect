package main

import (
	"crypto/rand"
	"time"
)

const (
	serverLease = 10 * time.Second
	clientLease = 8 * time.Second
	maxQueue    = 1000
)

type playback struct {
	Revision   int64    `json:"revision"`
	Intent     int64    `json:"intent"`
	Timeline   int64    `json:"timeline"`
	Queue      []string `json:"queue"`
	Index      int      `json:"index"`
	PositionMS int64    `json:"positionMs"`
	Playing    bool     `json:"playing"`
	Selected   string   `json:"selectedDeviceId,omitempty"`
	Pending    string   `json:"transferToDeviceId,omitempty"`
}

type accountState struct {
	playback
	Holder string `json:"holder,omitempty"`
	Lease  string `json:"lease,omitempty"`
}

type command struct {
	Type       string    `json:"type"`
	RequestID  string    `json:"requestId"`
	DeviceID   string    `json:"deviceId"`
	LeaseID    string    `json:"leaseId"`
	Ticket     string    `json:"ticket"`
	Queue      *[]string `json:"queue"`
	Index      *int      `json:"index"`
	PositionMS *int64    `json:"positionMs"`
	Intent     *int64    `json:"intent"`
	Ended      bool      `json:"ended"`
}

type leaseGrant struct {
	ID         string `json:"leaseId"`
	ValidForMS int64  `json:"validForMs"`
	Revision   int64  `json:"revision"`
}

func (s *accountState) release() {
	s.Holder, s.Lease = "", ""
	if s.Pending != "" {
		s.Selected, s.Pending = s.Pending, ""
	} else {
		s.Playing = false
	}
	s.Revision++
}

func (s *accountState) validPosition(index *int, position *int64) bool {
	return index != nil && *index >= 0 && *index < len(s.Queue) &&
		position != nil && *position >= 0
}

func (s *accountState) apply(peer *connection, devices map[string]*connection, c command) (*leaseGrant, string) {
	switch c.Type {
	case "select":
		if devices[c.DeviceID] == nil {
			return nil, "device_offline"
		}
		if s.Holder == "" {
			s.Selected = c.DeviceID
		} else if c.DeviceID != s.Selected || s.Pending != "" ||
			(c.DeviceID == peer.device.ID && s.Holder != peer.id) {
			s.Pending = c.DeviceID
		} else {
			return nil, ""
		}
		s.Revision++
		return nil, ""
	case "acquire":
		if s.Pending != "" {
			return nil, "transfer_pending"
		}
		if s.Selected != peer.device.ID {
			return nil, "device_not_selected"
		}
		if s.Holder != "" && s.Holder != peer.id {
			return nil, "lease_held"
		}
		if s.Holder == "" {
			if !s.Playing {
				return nil, "playback_paused"
			}
			s.Holder, s.Lease = peer.id, rand.Text()
			s.Revision++
		} else if c.LeaseID != s.Lease {
			return nil, "lease_lost"
		}
		return &leaseGrant{ID: s.Lease, ValidForMS: clientLease.Milliseconds(), Revision: s.Revision}, ""
	case "progress", "release":
		if s.Holder != peer.id || s.Lease != c.LeaseID {
			return nil, "lease_lost"
		}
		if c.Type == "progress" && s.Pending != "" {
			return nil, "transfer_pending"
		}
		if c.Type == "progress" || c.Index != nil || c.PositionMS != nil {
			if c.Intent == nil || !s.validPosition(c.Index, c.PositionMS) {
				return nil, "invalid_position"
			}
			if *c.Intent == s.Intent {
				s.Index, s.PositionMS = *c.Index, *c.PositionMS
				if c.Type == "progress" && c.Ended {
					s.Playing = false
					s.PositionMS = 0
					s.Intent++
					s.Timeline++
				}
			} else if c.Type == "progress" {
				return nil, "stale_intent"
			}
		}
		if c.Type == "release" {
			s.release()
		} else {
			s.Revision++
		}
		return nil, ""
	default:
		return nil, s.control(peer.device.ID, devices, c)
	}
}

func (s *accountState) control(sender string, devices map[string]*connection, c command) string {
	switch c.Type {
	case "queue", "play", "pause", "seek", "next", "previous":
	default:
		return "unknown_command"
	}
	if s.Pending != "" {
		return "transfer_pending"
	}
	if s.Selected != "" && devices[s.Selected] == nil {
		return "device_offline"
	}
	if c.Type == "queue" {
		if c.Queue == nil || len(*c.Queue) == 0 || len(*c.Queue) > maxQueue {
			return "invalid_queue"
		}
		for _, track := range *c.Queue {
			if track == "" || len(track) > 256 {
				return "invalid_queue"
			}
		}
		index, position := 0, int64(0)
		if c.Index != nil {
			index = *c.Index
		}
		if c.PositionMS != nil {
			position = *c.PositionMS
		}
		if index < 0 || index >= len(*c.Queue) || position < 0 {
			return "invalid_position"
		}
		if s.Selected == "" {
			s.Selected = sender
		}
		s.Queue, s.Index, s.PositionMS, s.Playing = *c.Queue, index, position, true
		s.Timeline++
	} else {
		if len(s.Queue) == 0 {
			return "empty_queue"
		}
		switch c.Type {
		case "play":
			if s.Playing {
				return ""
			}
			s.Playing = true
		case "pause":
			if !s.Playing {
				return ""
			}
			s.Playing = false
		case "seek":
			index := s.Index
			if c.Index != nil {
				index = *c.Index
			}
			if !s.validPosition(&index, c.PositionMS) {
				return "invalid_position"
			}
			s.Index, s.PositionMS = index, *c.PositionMS
			s.Timeline++
		case "next":
			if s.Index+1 == len(s.Queue) {
				return "end_of_queue"
			}
			s.Index, s.PositionMS = s.Index+1, 0
			s.Timeline++
		case "previous":
			if s.Index > 0 {
				s.Index--
			}
			s.PositionMS = 0
			s.Timeline++
		}
	}
	s.Intent++
	s.Revision++
	return ""
}
