package api

import (
	"errors"
	"net/http"

	"github.com/olhy-services/olhy-tiny-tunnel/internal/broker"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/logstore"
)

type topicListResponse struct {
	Topics []broker.TopicStats `json:"topics"`
}

func (s *Server) listTopics(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, topicListResponse{Topics: s.broker.ListTopics()})
}

type createTopicRequest struct {
	Name           string `json:"name"`
	Partitions     int    `json:"partitions"`
	RetentionMs    *int64 `json:"retention_ms"`
	RetentionBytes *int64 `json:"retention_bytes"`
	SegmentBytes   *int64 `json:"segment_bytes"`
}

func (s *Server) createTopic(w http.ResponseWriter, r *http.Request) {
	var req createTopicRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	meta, err := s.broker.CreateTopic(req.Name, broker.TopicOptions{
		Partitions:     req.Partitions,
		RetentionMs:    req.RetentionMs,
		RetentionBytes: req.RetentionBytes,
		SegmentBytes:   req.SegmentBytes,
	})
	if err != nil {
		s.writeBrokerError(w, err)
		return
	}
	s.record(r, "topic.create", meta.Name, "partitions="+itoa(meta.Partitions))
	st, err := s.broker.GetTopic(meta.Name)
	if err != nil {
		writeJSON(w, http.StatusCreated, meta)
		return
	}
	writeJSON(w, http.StatusCreated, st)
}

func (s *Server) getTopic(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("topic")
	st, err := s.broker.GetTopic(name)
	if err != nil {
		s.writeBrokerError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, st)
}

type updateTopicRequest struct {
	RetentionMs    *int64 `json:"retention_ms"`
	RetentionBytes *int64 `json:"retention_bytes"`
}

func (s *Server) updateTopic(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("topic")
	var req updateTopicRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	if req.RetentionMs == nil && req.RetentionBytes == nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "provide retention_ms and/or retention_bytes")
		return
	}
	st, err := s.broker.UpdateTopicRetention(name, req.RetentionMs, req.RetentionBytes)
	if err != nil {
		s.writeBrokerError(w, err)
		return
	}
	s.record(r, "topic.update", name, setJSON(req))
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) deleteTopic(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("topic")
	if err := s.broker.DeleteTopic(name); err != nil {
		s.writeBrokerError(w, err)
		return
	}
	s.record(r, "topic.delete", name, "")
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) purgeTopic(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("topic")
	if err := s.broker.PurgeTopic(name); err != nil {
		s.writeBrokerError(w, err)
		return
	}
	s.record(r, "topic.purge", name, "")
	st, err := s.broker.GetTopic(name)
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]string{"status": "purged"})
		return
	}
	writeJSON(w, http.StatusOK, st)
}

func (s *Server) writeBrokerError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, broker.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, broker.ErrExists):
		writeError(w, http.StatusConflict, "already_exists", err.Error())
	case errors.Is(err, broker.ErrInvalid), errors.Is(err, logstore.ErrTooLarge):
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
	case errors.Is(err, logstore.ErrSyncFailed):
		s.logger.Error("write refused after fsync failure", "error", err)
		writeError(w, http.StatusServiceUnavailable, "storage_failed", "storage failed, this broker no longer accepts writes")
	case errors.Is(err, broker.ErrClosed):
		writeError(w, http.StatusServiceUnavailable, "shutting_down", err.Error())
	default:
		s.logger.Error("request failed", "error", err)
		writeError(w, http.StatusInternalServerError, "internal_error", "internal server error")
	}
}

func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	neg := v < 0
	if neg {
		v = -v
	}
	var buf [20]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
