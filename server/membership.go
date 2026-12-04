package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	graphdb "github.com/mstrYoda/goraphdb"
)

// membershipProvider is implemented by the Raft-mode cluster manager.
type membershipProvider interface {
	IsLeader() bool
	Join(ctx context.Context, id, raftAddr, httpAddr string) error
	Leave(ctx context.Context, id string) error
	Snapshot() error
	ClusterMembers() (any, error)
}

func (s *Server) membership(w http.ResponseWriter) membershipProvider {
	if s.raftConsistency() != nil {
		if m, ok := s.cluster.(membershipProvider); ok {
			return m
		}
	}
	writeError(w, 400, "membership changes require raft replication mode")
	return nil
}

// JoinRequest is the body of POST /api/cluster/join.
type JoinRequest struct {
	NodeID   string `json:"node_id"`
	RaftAddr string `json:"raft_addr"`
	HTTPAddr string `json:"http_addr"`
}

// handleClusterJoin adds a node to the cluster (forwarded to the leader).
func (s *Server) handleClusterJoin(w http.ResponseWriter, r *http.Request) {
	m := s.membership(w)
	if m == nil {
		return
	}
	if !m.IsLeader() {
		if r.Header.Get(headerProxied) != "" {
			writeError(w, 503, "not the leader")
			return
		}
		s.proxyToLeader(w, r)
		return
	}
	var req JoinRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, 400, "invalid JSON body")
		return
	}
	if err := m.Join(r.Context(), req.NodeID, req.RaftAddr, req.HTTPAddr); err != nil {
		writeError(w, membershipErrStatus(err), err.Error())
		return
	}
	s.writeMembers(w, m)
}

// handleClusterLeave removes a node from the cluster (forwarded to the leader).
func (s *Server) handleClusterLeave(w http.ResponseWriter, r *http.Request) {
	m := s.membership(w)
	if m == nil {
		return
	}
	if !m.IsLeader() {
		if r.Header.Get(headerProxied) != "" {
			writeError(w, 503, "not the leader")
			return
		}
		s.proxyToLeader(w, r)
		return
	}
	if err := m.Leave(r.Context(), r.PathValue("id")); err != nil {
		writeError(w, membershipErrStatus(err), err.Error())
		return
	}
	s.writeMembers(w, m)
}

func (s *Server) handleClusterMembers(w http.ResponseWriter, _ *http.Request) {
	if m := s.membership(w); m != nil {
		s.writeMembers(w, m)
	}
}

// handleClusterSnapshot takes a Raft snapshot on this node now.
func (s *Server) handleClusterSnapshot(w http.ResponseWriter, _ *http.Request) {
	m := s.membership(w)
	if m == nil {
		return
	}
	if err := m.Snapshot(); err != nil {
		writeError(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"ok": true})
}

func (s *Server) writeMembers(w http.ResponseWriter, m membershipProvider) {
	members, err := m.ClusterMembers()
	if err != nil {
		writeError(w, 500, err.Error())
		return
	}
	writeJSON(w, 200, map[string]any{"members": members})
}

func membershipErrStatus(err error) int {
	if errors.Is(err, graphdb.ErrReadOnlyReplica) || errors.Is(err, graphdb.ErrWriteOutcomeUnknown) {
		return 503
	}
	return 400
}
