package api

import (
	"fmt"
	"net/http"
	"time"

	"github.com/olhy-services/olhy-tiny-tunnel/internal/broker"
)

type groupListResponse struct {
	Groups []broker.GroupStats `json:"groups"`
}

func (s *Server) listGroups(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, groupListResponse{Groups: s.broker.ListGroups("")})
}

func (s *Server) listTopicGroups(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	if _, err := s.broker.GetTopic(topic); err != nil {
		s.writeBrokerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, groupListResponse{Groups: s.broker.ListGroups(topic)})
}

func (s *Server) getGroup(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	group := r.PathValue("group")
	st, err := s.broker.GetGroup(group, topic)
	if err != nil {
		s.writeBrokerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) deleteGroup(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	group := r.PathValue("group")
	if err := s.broker.DeleteGroup(group, topic); err != nil {
		s.writeBrokerError(w, err)
		return
	}
	s.record(r, "group.delete", group, "topic="+topic)
	w.WriteHeader(http.StatusNoContent)
}

type ackRequest struct {
	Partition int     `json:"partition"`
	Offsets   []int64 `json:"offsets"`
}

type ackResponse struct {
	Partition       int   `json:"partition"`
	CommittedOffset int64 `json:"committed_offset"`
}

func (s *Server) ack(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	group := r.PathValue("group")
	var req ackRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	if len(req.Offsets) == 0 {
		writeError(w, http.StatusBadRequest, "invalid_request", "offsets cannot be empty")
		return
	}
	commit, err := s.broker.Ack(group, topic, req.Partition, req.Offsets)
	if err != nil {
		s.writeBrokerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ackResponse{Partition: req.Partition, CommittedOffset: commit})
}

type nackRequest struct {
	Partition int     `json:"partition"`
	Offsets   []int64 `json:"offsets"`
	Requeue   bool    `json:"requeue"`
	DelayMs   int64   `json:"delay_ms"`
}

// extend renews the visibility timeout of in-flight offsets. It is the HTTP
// equivalent of an in-progress acknowledgement: useful for work that can take
// longer than the visibility timeout.
func (s *Server) extend(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	group := r.PathValue("group")
	var req ackRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	if len(req.Offsets) == 0 {
		writeError(w, http.StatusBadRequest, "invalid_request", "offsets cannot be empty")
		return
	}
	commit, err := s.broker.Extend(group, topic, req.Partition, req.Offsets)
	if err != nil {
		s.writeBrokerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ackResponse{Partition: req.Partition, CommittedOffset: commit})
}

func (s *Server) nack(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	group := r.PathValue("group")
	var req nackRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	if len(req.Offsets) == 0 {
		writeError(w, http.StatusBadRequest, "invalid_request", "offsets cannot be empty")
		return
	}
	if req.DelayMs < 0 || req.DelayMs > 3600000 {
		writeError(w, http.StatusBadRequest, "invalid_request", "delay_ms must be between 0 and 3600000")
		return
	}
	commit, err := s.broker.Nack(group, topic, req.Partition, req.Offsets, req.Requeue, time.Duration(req.DelayMs)*time.Millisecond)
	if err != nil {
		s.writeBrokerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ackResponse{Partition: req.Partition, CommittedOffset: commit})
}

type resetGroupRequest struct {
	Partition *int       `json:"partition"`
	Offset    string     `json:"offset"`
	Timestamp *time.Time `json:"timestamp"`
}

func (s *Server) resetGroup(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	group := r.PathValue("group")
	var req resetGroupRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	if req.Offset == "" && req.Timestamp == nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "offset or timestamp is required")
		return
	}
	if req.Offset != "" && req.Timestamp != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "use offset or timestamp, not both")
		return
	}
	if err := s.broker.ResetGroup(group, topic, req.Partition, req.Offset, req.Timestamp); err != nil {
		s.writeBrokerError(w, err)
		return
	}
	target := group
	if req.Partition != nil {
		target = fmt.Sprintf("%s partition %d", group, *req.Partition)
	}
	detail := "offset=" + req.Offset
	if req.Timestamp != nil {
		detail = "timestamp=" + req.Timestamp.UTC().Format(time.RFC3339Nano)
	}
	s.record(r, "group.reset", target, detail)
	st, err := s.broker.GetGroup(group, topic)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]string{"status": "reset"})
		return
	}
	writeJSON(w, http.StatusOK, st)
}
