package api

import "net/http"

// telemetrySnapshot records (when due) and returns the short activity history
// used by the console overview.
func (s *Server) telemetrySnapshot(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.sampler.Snapshot())
}
