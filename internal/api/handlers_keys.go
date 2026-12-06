package api

import (
	"net/http"

	"github.com/olhy-services/olhy-tiny-tunnel/internal/auth"
	"github.com/olhy-services/olhy-tiny-tunnel/internal/config"
)

type keyListResponse struct {
	Keys      []auth.View `json:"keys"`
	AuthModel string      `json:"auth_model"`
}

func (s *Server) listKeys(w http.ResponseWriter, r *http.Request) {
	envKeys, dynamic := s.keys.List()
	all := make([]auth.View, 0, len(envKeys)+len(dynamic))
	all = append(all, envKeys...)
	all = append(all, dynamic...)
	writeJSON(w, http.StatusOK, keyListResponse{Keys: all, AuthModel: "bearer"})
}

type createKeyRequest struct {
	Name string      `json:"name"`
	Role config.Role `json:"role"`
}

type createKeyResponse struct {
	Key   auth.View `json:"key"`
	Token string    `json:"token"`
}

func (s *Server) createKey(w http.ResponseWriter, r *http.Request) {
	var req createKeyRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	if req.Role == "" {
		req.Role = config.RoleWrite
	}
	view, token, err := s.keys.Create(req.Name, req.Role)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	s.record(r, "key.create", view.ID, "name="+view.Name+" role="+string(view.Role))
	writeJSON(w, http.StatusCreated, createKeyResponse{Key: view, Token: token})
}

func (s *Server) deleteKey(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if err := s.keys.Delete(id); err != nil {
		writeError(w, http.StatusNotFound, "not_found", err.Error())
		return
	}
	s.record(r, "key.delete", id, "")
	w.WriteHeader(http.StatusNoContent)
}
