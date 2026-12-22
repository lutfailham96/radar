package k8s

import (
	"context"
	"errors"
	"io"
	"testing"
)

// ensureInstalledConnection makes sure the default slot has an installed
// connection to admit, the way the identity tests set one up.
func ensureInstalledConnection(t *testing.T) *Connection {
	t.Helper()
	if Current() != nil {
		return Current()
	}
	clientMu.Lock()
	defer clientMu.Unlock()
	if Current() == nil {
		installedConn.Store(&Connection{})
	}
	return Current()
}

// fleetSlotFixture registers a fleet slot keyed key and returns it. The fleet
// registry is process state; the cleanup detaches the slot so a later test
// starts from the single-cluster baseline.
func fleetSlotFixture(t *testing.T, key string) *clusterSlot {
	t.Helper()
	// A fresh fixture: the slot must start with nothing serving.
	t.Cleanup(func() {
		if slot, ok := slotFor(key); ok {
			slot.closeAdmissions()
			slot.setInstalled(nil)
		}
		removeSlot(key)
	})
	return registerSlot(key)
}

// A second slot is admitted and served while the default slot keeps serving:
// admitting one cluster no longer retires the other.
func TestFleetAdmitsSecondSlotWhileDefaultKeepsServing(t *testing.T) {
	t.Cleanup(SnapshotTestConnection())
	clearTestConnectionIdentity()
	ensureInstalledConnection(t)

	if !AdmitStartup(t.Context(), Current(), ConnectionStatus{State: StateConnected, Context: "default"}) {
		t.Fatal("default admission was refused")
	}
	defaultID := ServingConnectionID()
	if defaultID == "" {
		t.Fatal("default slot has no serving connection")
	}

	slot := fleetSlotFixture(t, "kind-prod")
	conn := &Connection{slot: slot}
	slot.setInstalled(conn)
	ok, status, changed, _ := slot.admit(t.Context(), conn, ConnectionStatus{State: StateConnected, Context: "prod"}, nil)
	if !ok {
		t.Fatal("second slot admission was refused while the default slot was serving")
	}
	if !changed || status.State != StateConnected || status.ConnectionID == "" {
		t.Fatalf("second slot published %+v (changed %v), want a connected status with an ID", status, changed)
	}
	if status.ConnectionID == defaultID {
		t.Fatalf("second slot reused the default slot's admission ID %q", defaultID)
	}
	if got := slot.ServingID(); got != status.ConnectionID {
		t.Fatalf("slot serving ID %q, want published %q", got, status.ConnectionID)
	}
	if ServingConnectionID() != defaultID {
		t.Fatalf("admitting a fleet slot changed the default slot's serving ID to %q", ServingConnectionID())
	}
	if got := GetConnectionStatus().State; got != StateConnected {
		t.Fatalf("default slot status = %s, want connected", got)
	}
}

// A fleet slot has its own admission: retiring it leaves the default slot's
// bound request still bound.
func TestFleetSlotRetirementLeavesDefaultBound(t *testing.T) {
	t.Cleanup(SnapshotTestConnection())
	clearTestConnectionIdentity()
	ensureInstalledConnection(t)

	if !AdmitStartup(t.Context(), Current(), ConnectionStatus{State: StateConnected, Context: "default"}) {
		t.Fatal("default admission was refused")
	}
	defaultAdmission, err := CaptureServingConnection()
	if err != nil {
		t.Fatal(err)
	}
	defaultCtx := defaultAdmission.Bind(context.Background())

	slot := fleetSlotFixture(t, "kind-prod")
	conn := &Connection{slot: slot}
	slot.setInstalled(conn)
	if ok, _, _, _ := slot.admit(t.Context(), conn, ConnectionStatus{State: StateConnected, Context: "prod"}, nil); !ok {
		t.Fatal("second slot admission was refused")
	}
	fleetAdmission, err := CaptureSlotConnection("kind-prod")
	if err != nil {
		t.Fatal(err)
	}
	fleetCtx := fleetAdmission.Bind(context.Background())

	slot.retire()
	if StillBound(fleetCtx) {
		t.Fatal("a request bound to a retired fleet slot reported still bound")
	}
	if !StillBound(defaultCtx) {
		t.Fatal("retiring a fleet slot retired a request bound to the default slot")
	}
	if _, err := CaptureSlotConnection("kind-prod"); !errors.Is(err, ErrNoServingConnection) {
		t.Fatalf("capture on a retired slot = %v, want ErrNoServingConnection", err)
	}
}

// A connection built for one slot cannot be admitted into another.
func TestFleetRefusesCandidateFromAnotherSlot(t *testing.T) {
	slotA := fleetSlotFixture(t, "kind-a")
	slotB := fleetSlotFixture(t, "kind-b")

	conn := &Connection{slot: slotA}
	slotA.setInstalled(conn)
	if ok, _, _, _ := slotB.admit(t.Context(), conn, ConnectionStatus{State: StateConnected}, nil); ok {
		t.Fatal("slot b admitted a connection built for slot a")
	}
}

// Closing the fleet admissions retires every slot, not only the default one.
func TestFleetCloseAdmissionsRetiresEverySlot(t *testing.T) {
	t.Cleanup(SnapshotTestConnection())
	clearTestConnectionIdentity()
	ensureInstalledConnection(t)

	if !AdmitStartup(t.Context(), Current(), ConnectionStatus{State: StateConnected, Context: "default"}) {
		t.Fatal("default admission was refused")
	}
	slot := fleetSlotFixture(t, "kind-prod")
	conn := &Connection{slot: slot}
	slot.setInstalled(conn)
	if ok, _, _, _ := slot.admit(t.Context(), conn, ConnectionStatus{State: StateConnected}, nil); !ok {
		t.Fatal("second slot admission was refused")
	}

	CloseConnectionAdmissions()
	if slot.ServingID() != "" {
		t.Fatal("shutdown left a fleet slot serving")
	}
	if ok, _, _, _ := slot.admit(t.Context(), &Connection{slot: slot}, ConnectionStatus{State: StateConnected}, nil); ok {
		t.Fatal("a fleet slot admitted a connection after shutdown")
	}
}

// The cluster listing reports the default slot first and every fleet slot
// with its own status.
func TestFleetListingReportsEverySlot(t *testing.T) {
	t.Cleanup(SnapshotTestConnection())
	clearTestConnectionIdentity()
	ensureInstalledConnection(t)

	if !AdmitStartup(t.Context(), Current(), ConnectionStatus{State: StateConnected, Context: "default"}) {
		t.Fatal("default admission was refused")
	}
	slot := fleetSlotFixture(t, "kind-prod")
	slot.name = "prod"
	conn := &Connection{slot: slot}
	slot.setInstalled(conn)
	if ok, _, _, _ := slot.admit(t.Context(), conn, ConnectionStatus{State: StateConnected, Context: "prod"}, nil); !ok {
		t.Fatal("second slot admission was refused")
	}

	list := ListClusterSlots()
	if len(list) < 2 {
		t.Fatalf("listing has %d slots, want the default slot and the fleet slot", len(list))
	}
	if list[0].Key != defaultSlotKey || !list[0].Current {
		t.Fatalf("first listed slot = %+v, want the default slot marked current", list[0])
	}
	var found bool
	for _, view := range list {
		if view.Key != "kind-prod" {
			continue
		}
		found = true
		if view.Name != "prod" || view.Current || !view.Admitted || view.Status.State != StateConnected {
			t.Fatalf("fleet slot listed as %+v", view)
		}
	}
	if !found {
		t.Fatal("the fleet slot is missing from the listing")
	}
	if !ClusterSlotForKey("kind-prod") || ClusterSlotForKey("nope") {
		t.Fatal("ClusterSlotForKey disagrees with the registry")
	}
}

// Attaching a key twice fails instead of replacing a serving slot.
func TestFleetAttachRejectsDuplicateKey(t *testing.T) {
	slot := fleetSlotFixture(t, "kind-prod")
	err := AttachCluster(context.Background(), slot.key, "some-context")
	if err == nil {
		t.Fatal("AttachCluster accepted a key that is already attached")
	}
}

// A rejected candidate is closed, so a build that lost the race does not leak
// its clients.
func TestFleetRejectedCandidateIsClosed(t *testing.T) {
	slot := fleetSlotFixture(t, "kind-prod")
	conn := &Connection{slot: slot}
	slot.setInstalled(conn)
	if ok, _, _, _ := slot.admit(t.Context(), conn, ConnectionStatus{State: StateConnected}, nil); !ok {
		t.Fatal("first admission was refused")
	}

	duplicate := &Connection{slot: slot}
	duplicateSet := make(admissionTestSet)
	if ok, _, _, _ := slot.admit(t.Context(), duplicate, ConnectionStatus{State: StateConnected}, func(context.Context, *Connection) (io.Closer, func()) {
		return duplicateSet, nil
	}); ok {
		t.Fatal("a second admission into a serving slot was accepted")
	}
	if !duplicate.closed.Load() {
		t.Fatal("the rejected candidate was not closed")
	}
}
