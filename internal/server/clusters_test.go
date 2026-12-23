package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/skyhook-io/radar/internal/k8s"
)

func withURLParam(r *http.Request, name, value string) *http.Request {
	routeContext := chi.NewRouteContext()
	routeContext.URLParams.Add(name, value)
	return r.WithContext(context.WithValue(r.Context(), chi.RouteCtxKey, routeContext))
}

func TestClusterRoutesListAttachedSlots(t *testing.T) {
	t.Cleanup(k8s.SnapshotTestConnection())
	k8s.PublishTestConnectionStatus(k8s.ConnectionStatus{State: k8s.StateConnected, Context: "active"})
	t.Cleanup(k8s.InstallTestFleetConnection("kind-prod", "prod"))

	srv := &Server{}
	rec := httptest.NewRecorder()
	srv.handleListClusters(rec, httptest.NewRequest(http.MethodGet, "/api/clusters", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body.String())
	}
	var body struct {
		Clusters []k8s.ClusterSlot `json:"clusters"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Clusters) < 2 {
		t.Fatalf("listed %d clusters, want the active cluster and the attached one: %s", len(body.Clusters), rec.Body.String())
	}
	if body.Clusters[0].Key != "" || !body.Clusters[0].Current || body.Clusters[0].Status.State != k8s.StateConnected {
		t.Fatalf("first cluster = %+v, want the active cluster", body.Clusters[0])
	}
	var found bool
	for _, c := range body.Clusters {
		if c.Key == "kind-prod" {
			found = true
			if c.Name != "prod" || c.Current || !c.Admitted {
				t.Fatalf("attached cluster listed as %+v", c)
			}
		}
	}
	if !found {
		t.Fatal("the attached cluster is missing from /api/clusters")
	}
}

func TestClusterRoutesDetachUnknownCluster(t *testing.T) {
	srv := &Server{}
	rec := httptest.NewRecorder()
	srv.handleDetachCluster(rec, withURLParam(httptest.NewRequest(http.MethodDelete, "/api/clusters/nope", nil), "key", "nope"))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404: %s", rec.Code, rec.Body.String())
	}
}

// The fleet handlers are only reachable when setupAppRoutes mounts them; a
// handler-only test passes even when the route is missing from the router.
func TestClusterRoutesAreWiredOnTheRealRouter(t *testing.T) {
	srv := New(Config{DevMode: true})
	want := map[string]bool{
		"GET /api/clusters":          false,
		"POST /api/clusters/{key}":   false,
		"DELETE /api/clusters/{key}": false,
	}
	err := chi.Walk(srv.router, func(method, route string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		key := method + " " + route
		if _, ok := want[key]; ok {
			want[key] = true
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk: %v", err)
	}
	for route, seen := range want {
		if !seen {
			t.Errorf("%s is not mounted on the router", route)
		}
	}
}

// A request naming a cluster runs against that cluster's connection, not the
// active one.
func TestRequestBindingPinsNamedCluster(t *testing.T) {
	t.Cleanup(k8s.SnapshotTestConnection())
	k8s.PublishTestConnectionStatus(k8s.ConnectionStatus{State: k8s.StateConnected, Context: "active"})
	t.Cleanup(k8s.InstallTestFleetConnection("kind-prod", "prod"))

	var got, active *k8s.Connection
	var boundCluster string
	handler := bindRequestConnection(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		got = k8s.ConnectionFrom(r.Context())
		boundCluster = k8s.ClusterSlotFrom(r.Context())
	}))
	req := httptest.NewRequest(http.MethodGet, "/api/resources/pods", nil)
	req.Header.Set("X-Radar-Cluster", "kind-prod")
	handler.ServeHTTP(httptest.NewRecorder(), req)

	active = k8s.Current()
	if got == nil {
		t.Fatal("a request naming a cluster was left unbound")
	}
	if got == active {
		t.Fatal("a request naming a fleet cluster was bound to the active cluster's connection")
	}
	if boundCluster != "kind-prod" {
		t.Fatalf("bound slot = %q, want kind-prod", boundCluster)
	}
}

func TestRequestBindingRejectsUnknownCluster(t *testing.T) {
	handler := bindRequestConnection(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Fatal("an unknown cluster was served")
	}))
	req := httptest.NewRequest(http.MethodGet, "/api/resources/pods", nil)
	req.Header.Set("X-Radar-Cluster", "nope")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404: %s", rec.Code, rec.Body.String())
	}
}
