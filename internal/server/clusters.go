package server

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"

	"github.com/skyhook-io/radar/internal/k8s"
)

// clusterListResponse is the body of GET /api/clusters. The default slot is
// listed first with an empty key: it is the active kubeconfig context, the
// cluster Radar serves when a request names none.
type clusterListResponse struct {
	Clusters []k8s.ClusterSlot `json:"clusters"`
	Active   string            `json:"active"`
}

type attachClusterRequest struct {
	Context string `json:"context"`
}

func (s *Server) handleListClusters(w http.ResponseWriter, r *http.Request) {
	s.writeJSON(w, clusterListResponse{
		Clusters: k8s.ListClusterSlots(),
		Active:   "",
	})
}

// handleAttachCluster serves one more kubeconfig context alongside the active
// cluster, with its own connection and caches. The active cluster is untouched.
func (s *Server) handleAttachCluster(w http.ResponseWriter, r *http.Request) {
	if !s.requireConfigEditable(w, r) {
		return
	}
	key := strings.TrimSpace(chi.URLParam(r, "key"))
	if key == "" {
		s.writeError(w, http.StatusBadRequest, "cluster key is required")
		return
	}
	if key == "/" || strings.ContainsAny(key, "/ \t") {
		s.writeError(w, http.StatusBadRequest, "cluster key cannot contain whitespace or slashes")
		return
	}
	var body attachClusterRequest
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		s.writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if strings.TrimSpace(body.Context) == "" {
		s.writeError(w, http.StatusBadRequest, "context is required")
		return
	}
	if err := k8s.AttachCluster(r.Context(), key, body.Context); err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, k8s.ErrUnknownClusterSlot) {
			status = http.StatusNotFound
		}
		s.writeError(w, status, err.Error())
		return
	}
	s.writeJSON(w, clusterListResponse{Clusters: k8s.ListClusterSlots()})
}

func (s *Server) handleDetachCluster(w http.ResponseWriter, r *http.Request) {
	if !s.requireConfigEditable(w, r) {
		return
	}
	key := strings.TrimSpace(chi.URLParam(r, "key"))
	if err := k8s.DetachCluster(key); err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, k8s.ErrUnknownClusterSlot) {
			status = http.StatusNotFound
		}
		s.writeError(w, status, err.Error())
		return
	}
	s.writeJSON(w, clusterListResponse{Clusters: k8s.ListClusterSlots()})
}
