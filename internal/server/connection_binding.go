package server

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/skyhook-io/radar/internal/k8s"
)

func bindRequestConnection(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isConnectionLifecycleRequest(r) {
			next.ServeHTTP(w, r)
			return
		}
		if key := requestClusterKey(r); key != "" {
			ctx, err := k8s.BindClusterSlot(r.Context(), key)
			if err != nil {
				writeClusterBindingError(w, key, err)
				return
			}
			next.ServeHTTP(w, r.WithContext(ctx))
			return
		}
		next.ServeHTTP(w, r.WithContext(k8s.CaptureConnection(r.Context())))
	})
}

// clusterHeader names the fleet cluster a request is about; clusterParam
// carries it on a WebSocket URL, where a browser cannot set headers.
const (
	clusterHeader = "X-Radar-Cluster"
	clusterParam  = "cluster"
)

// requestClusterKey returns the cluster a request names, if any. Empty means
// the active kubeconfig context, as before fleets existed.
func requestClusterKey(r *http.Request) string {
	key := strings.TrimSpace(r.Header.Get(clusterHeader))
	if key == "" {
		key = strings.TrimSpace(r.URL.Query().Get(clusterParam))
	}
	return key
}

// writeClusterBindingError refuses a request naming a cluster Radar does not
// serve, before any Kubernetes work.
func writeClusterBindingError(w http.ResponseWriter, key string, err error) {
	status := http.StatusServiceUnavailable
	code := errCodeClusterUnavailable
	message := "That cluster has no usable connection right now. Try again once it is connected."
	if errors.Is(err, k8s.ErrUnknownClusterSlot) {
		status = http.StatusNotFound
		code = errCodeUnknownCluster
		message = "Radar does not serve a cluster named \"" + key + "\"."
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": message, "error_code": code})
}

// Connection-lifecycle routes change or report the active connection and then
// read the new one, so they must not stay pinned to the pre-switch connection.
func isConnectionLifecycleRequest(r *http.Request) bool {
	p := r.URL.Path
	switch r.Method {
	case http.MethodGet:
		return p == "/api/connection" || p == "/api/clusters"
	case http.MethodPost:
		return p == "/api/connection/retry" ||
			p == "/api/cluster/namespace" ||
			strings.HasPrefix(p, "/api/contexts/") ||
			strings.HasPrefix(p, "/api/clusters/") ||
			(strings.HasPrefix(p, "/api/capi/clusters/") && strings.HasSuffix(p, "/connect"))
	case http.MethodDelete:
		return strings.HasPrefix(p, "/api/clusters/")
	}
	return false
}

// connectionHeader carries the connection a browser tab is on; connectionParam
// carries it on a WebSocket URL.
const (
	connectionHeader = "X-Radar-Connection"
	connectionParam  = "connection"
)

const (
	errCodeContextChanged     = "context_changed"
	errCodeClusterUnavailable = "cluster_unavailable"
	errCodeUnknownCluster     = "unknown_cluster"
)

// bindWrite admits a write against the connection the caller is showing.
//
// It captures the serving connection's ID, clients and discovery in one step
// and runs the handler on that capture, so a switch that lands mid-request
// can't redirect the write. A request that names a connection other than the
// one serving is refused before any Kubernetes work; one that names none is
// admitted against the current connection (API and MCP callers, older UIs).
func (s *Server) bindWrite(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		admitted, ok := s.admitWrite(w, r)
		if !ok {
			return
		}
		next(w, r.WithContext(admitted.Bind(r.Context())))
	}
}

func (s *Server) bindWriteHandler(next http.Handler) http.Handler {
	return s.bindWrite(next.ServeHTTP)
}

type connectionAdmissionState int

const (
	admissionAllowed connectionAdmissionState = iota
	admissionUnavailable
	admissionContextChanged
)

// captureRequestConnection returns the serving connection of the cluster the
// request names, or of the active cluster when it names none.
func captureRequestConnection(r *http.Request) (k8s.Admission, error) {
	if key := requestClusterKey(r); key != "" {
		return k8s.CaptureSlotConnection(key)
	}
	return k8s.CaptureServingConnection()
}

// admitConnection captures the serving connection and verifies any caller-named
// connection ID against it. Shared by bindWrite/admitWrite and the D4
// resource-action handlers, which each encode rejections in their own envelope.
func admitConnection(r *http.Request) (k8s.Admission, connectionAdmissionState, error) {
	admitted, err := captureRequestConnection(r)
	if err != nil {
		return k8s.Admission{}, admissionUnavailable, err
	}
	want := r.Header.Get(connectionHeader)
	if want == "" {
		// A browser can't set headers on a WebSocket; it names the connection in the URL.
		want = r.URL.Query().Get(connectionParam)
	}
	if connectionIdentityPublished() && want != "" && want != admitted.ID() {
		return k8s.Admission{}, admissionContextChanged, nil
	}
	// Refused before any Kubernetes work: sent now, the write would wait out a
	// transport timeout and fail with a raw network error.
	if admitted.APIUnreachable() {
		return k8s.Admission{}, admissionUnavailable, k8s.ErrClusterUnreachable
	}
	return admitted, admissionAllowed, nil
}

// admitWrite is bindWrite's check: it captures the serving connection, or
// answers the refusal and returns false. For handlers that only learn from
// the body whether a request writes to the cluster.
func (s *Server) admitWrite(w http.ResponseWriter, r *http.Request) (k8s.Admission, bool) {
	admitted, state, err := admitConnection(r)
	switch state {
	case admissionUnavailable:
		if errors.Is(err, k8s.ErrClusterUnreachable) {
			s.writeErrorCode(w, http.StatusServiceUnavailable, errCodeClusterUnavailable,
				"Nothing was changed: Radar can't reach the cluster's API server right now. Try again once it answers.")
			return k8s.Admission{}, false
		}
		// Nothing serving: a switch, rescope or rebuild in progress, a lost
		// connection, or shutdown. The caller can retry once one is serving.
		s.writeErrorCode(w, http.StatusServiceUnavailable, errCodeClusterUnavailable,
			"Nothing was changed: Radar has no usable cluster connection right now. Try again once it is connected.")
		return k8s.Admission{}, false
	case admissionContextChanged:
		s.writeErrorCode(w, http.StatusConflict, errCodeContextChanged,
			"Nothing was changed: the cluster changed since this view loaded. Check the current cluster and try again.")
		return k8s.Admission{}, false
	}
	return admitted, true
}

// execWrite is bindWrite for routes that --disable-exec turns off: that
// refusal names the setting, so it comes before the connection check.
func (s *Server) execWrite(next http.HandlerFunc) http.HandlerFunc {
	bound := s.bindWrite(next)
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.requireExecEnabled(w) {
			return
		}
		bound(w, r)
	}
}

// connectionIdentityPublished reports whether browsers see connection IDs.
// Only a Radar on a person's machine can change clusters; a Radar in a pod
// serves one cluster for its whole life, and during a rolling update two of its
// pods (each with its own IDs) answer the same browser, so it publishes none and
// its browsers bind nothing.
func connectionIdentityPublished() bool {
	return !k8s.FixedTarget()
}

// publishedStatus is a status as browsers may see it: without identity where
// none is published.
func publishedStatus(status k8s.ConnectionStatus) k8s.ConnectionStatus {
	if !connectionIdentityPublished() {
		status.ConnectionID = ""
	}
	return status
}

// connectionIdentityFields adds the publisher-derived fields to a status map:
// the connection ID where it is published, and since when the serving
// connection's API server has stopped answering.
func connectionIdentityFields(status k8s.ConnectionStatus, into map[string]any) map[string]any {
	if connectionIdentityPublished() {
		into["connectionId"] = status.ConnectionID
	}
	if status.APIUnreachableSince != "" {
		into["apiUnreachableSince"] = status.APIUnreachableSince
	}
	return into
}
