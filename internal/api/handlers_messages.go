package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/olhy-services/olhy-tiny-tunnel/internal/broker"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/logstore"
)

type publishResponse struct {
	Published []broker.PublishResult `json:"published"`
}

func (s *Server) publishMessages(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	var req publishRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	if len(req.Messages) == 0 {
		writeError(w, http.StatusBadRequest, "invalid_request", "messages cannot be empty")
		return
	}
	if len(req.Messages) > s.cfg.MaxBatch {
		writeError(w, http.StatusBadRequest, "invalid_request", fmt.Sprintf("batch of %d exceeds the limit of %d", len(req.Messages), s.cfg.MaxBatch))
		return
	}
	msgs := make([]broker.PublishMessage, len(req.Messages))
	for i, m := range req.Messages {
		pm, err := m.toBroker()
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", fmt.Sprintf("message %d: %s", i, err.Error()))
			return
		}
		msgs[i] = pm
	}
	results, err := s.broker.Publish(topic, msgs)
	if err != nil {
		s.writeBrokerError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, publishResponse{Published: results})
}

type readResponse struct {
	Topic      string       `json:"topic"`
	Partition  int          `json:"partition"`
	Messages   []apiMessage `json:"messages"`
	NextOffset int64        `json:"next_offset"`
}

func (s *Server) readMessages(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	partition := intQuery(r, "partition", 0)
	limit := intQuery(r, "limit", 50)
	if limit < 1 || limit > 1000 {
		writeError(w, http.StatusBadRequest, "invalid_request", "limit must be between 1 and 1000")
		return
	}
	st, err := s.broker.GetTopic(topic)
	if err != nil {
		s.writeBrokerError(w, err)
		return
	}
	if partition < 0 || partition >= len(st.Partitions) {
		writeError(w, http.StatusBadRequest, "invalid_request", fmt.Sprintf("partition %d out of range", partition))
		return
	}
	ps := st.Partitions[partition]
	offset, err := parseOffset(r.URL.Query().Get("offset"), ps.OldestOffset, ps.NextOffset)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", "offset must be earliest, latest or a non-negative number")
		return
	}
	records, err := s.broker.Read(topic, partition, offset, limit)
	if err != nil {
		if errors.Is(err, logstore.ErrOffsetOutOfRange) {
			writeError(w, http.StatusBadRequest, "offset_out_of_range", fmt.Sprintf("offset %d is older than the oldest retained offset %d", offset, ps.OldestOffset))
			return
		}
		s.writeBrokerError(w, err)
		return
	}
	out := readResponse{Topic: topic, Partition: partition, Messages: make([]apiMessage, 0, len(records)), NextOffset: offset}
	for _, rec := range records {
		out.Messages = append(out.Messages, recordToAPI(topic, partition, rec))
		out.NextOffset = rec.Offset + 1
	}
	writeJSON(w, http.StatusOK, out)
}

type consumeRequest struct {
	Group       string `json:"group"`
	Consumer    string `json:"consumer"`
	MaxMessages int    `json:"max_messages"`
	MaxWaitMs   int64  `json:"max_wait_ms"`
	Partition   *int   `json:"partition"`
}

type consumeResponse struct {
	Messages   []apiMessage `json:"messages"`
	Partitions []int        `json:"partitions"`
	Lag        int64        `json:"lag"`
}

func (s *Server) consume(w http.ResponseWriter, r *http.Request) {
	topic := r.PathValue("topic")
	var req consumeRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	if req.MaxMessages == 0 {
		req.MaxMessages = 10
	}
	if req.MaxMessages < 1 || req.MaxMessages > 1000 {
		writeError(w, http.StatusBadRequest, "invalid_request", "max_messages must be between 1 and 1000")
		return
	}
	if req.MaxWaitMs < 0 || req.MaxWaitMs > 30000 {
		writeError(w, http.StatusBadRequest, "invalid_request", "max_wait_ms must be between 0 and 30000")
		return
	}
	res, err := s.broker.ConsumeContext(r.Context(), broker.ConsumeRequest{
		Topic:       topic,
		Group:       req.Group,
		Consumer:    req.Consumer,
		MaxMessages: req.MaxMessages,
		MaxWait:     time.Duration(req.MaxWaitMs) * time.Millisecond,
		Partition:   req.Partition,
	})
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return
		}
		s.writeBrokerError(w, err)
		return
	}
	out := consumeResponse{
		Messages:   make([]apiMessage, 0, len(res.Messages)),
		Partitions: res.Partitions,
		Lag:        res.Lag,
	}
	for _, m := range res.Messages {
		out.Messages = append(out.Messages, messageToAPI(m))
	}
	writeJSON(w, http.StatusOK, out)
}
