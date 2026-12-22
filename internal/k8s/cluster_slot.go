package k8s

import (
	"context"
	"errors"
	"io"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// defaultSlotKey names the slot Radar serves when a request names no cluster.
// It is the active kubeconfig context: the single-cluster behaviour Radar has
// always had, and the slot every legacy caller and test fixture talks to.
const defaultSlotKey = ""

// ErrUnknownClusterSlot is returned when a request names a cluster Radar does
// not serve.
var ErrUnknownClusterSlot = errors.New("unknown cluster")

// clusterSlot owns the connection state of one cluster Radar serves. Radar
// serves the default slot on its own; a fleet adds slots, each with its own
// connection, admission ID, status and recovery debt, so admitting one cluster
// never retires another.
//
// The default slot keeps its state in the package-level variables the rest of
// the package (and its tests) already use; every other slot keeps its own.
type clusterSlot struct {
	// key is the stable name requests select this slot with. Empty for the
	// default slot.
	key string

	mu     sync.RWMutex
	conn   *Connection
	status ConnectionStatus
	closed bool
	// recoveryOwed is this slot's runtime-auth recovery debt.
	recoveryOwed atomic.Bool

	// name is the slot's display name, from the cluster listing.
	name string

	// installed is the slot's candidate connection, the fleet counterpart of
	// installedConn. The default slot keeps using installedConn.
	installed atomic.Pointer[Connection]
}

// installedConn returns the slot's candidate connection: the connection its
// caches belong to while they initialize, before admission.
func (s *clusterSlot) installedConn() *Connection {
	if s.isDefault() {
		return installedConn.Load()
	}
	return s.installed.Load()
}

// isCurrent reports whether c is this slot's installed candidate. The fleet
// slots keep their own candidate; the default slot's is the package variable.
func (s *clusterSlot) isCurrent(c *Connection) bool {
	if s.isDefault() {
		// The default slot's candidate is the package-level installed
		// connection; cacheIsCurrent compares against Current for it.
		return true
	}
	return s.installed.Load() == c
}

// setInstalled records the slot's candidate connection.
func (s *clusterSlot) setInstalled(c *Connection) {
	if s.isDefault() {
		installedConn.Store(c)
		return
	}
	s.installed.Store(c)
}

func newClusterSlot(key string) *clusterSlot {
	return &clusterSlot{key: key}
}

func (s *clusterSlot) isDefault() bool { return s.key == defaultSlotKey }

// The accessors below route the default slot to the package variables so the
// single-cluster paths and their fixtures keep their exact storage.

func (s *clusterSlot) lock() {
	if s.isDefault() {
		connectionStatusMu.Lock()
		return
	}
	s.mu.Lock()
}

func (s *clusterSlot) unlock() {
	if s.isDefault() {
		connectionStatusMu.Unlock()
		return
	}
	s.mu.Unlock()
}

func (s *clusterSlot) rlock() {
	if s.isDefault() {
		connectionStatusMu.RLock()
		return
	}
	s.mu.RLock()
}

func (s *clusterSlot) runlock() {
	if s.isDefault() {
		connectionStatusMu.RUnlock()
		return
	}
	s.mu.RUnlock()
}

func (s *clusterSlot) connPtr() *(*Connection) {
	if s.isDefault() {
		return &serving
	}
	return &s.conn
}

func (s *clusterSlot) statusPtr() *ConnectionStatus {
	if s.isDefault() {
		return &connectionStatus
	}
	return &s.status
}

func (s *clusterSlot) closedPtr() *bool {
	if s.isDefault() {
		return &admissionsClosed
	}
	return &s.closed
}

func (s *clusterSlot) owed() *atomic.Bool {
	if s.isDefault() {
		return &runtimeAuthRecoveryOwed
	}
	return &s.recoveryOwed
}

// clusterFleet is the process registry of cluster slots. The default slot is
// created with the fleet so the single-cluster paths always have one.
type clusterFleet struct {
	mu    sync.RWMutex
	slots map[string]*clusterSlot
	order []string
}

var fleet = newClusterFleet()

func newClusterFleet() *clusterFleet {
	f := &clusterFleet{slots: map[string]*clusterSlot{}}
	f.slots[defaultSlotKey] = newClusterSlot(defaultSlotKey)
	f.order = []string{defaultSlotKey}
	return f
}

// defaultSlot returns the slot serving the active kubeconfig context.
func defaultSlot() *clusterSlot {
	fleet.mu.RLock()
	defer fleet.mu.RUnlock()
	return fleet.slots[defaultSlotKey]
}

// slotFor returns the slot registered under key, if any.
func slotFor(key string) (*clusterSlot, bool) {
	fleet.mu.RLock()
	defer fleet.mu.RUnlock()
	slot, ok := fleet.slots[key]
	return slot, ok
}

// registerSlot returns the slot for key, creating it when absent.
func registerSlot(key string) *clusterSlot {
	fleet.mu.Lock()
	defer fleet.mu.Unlock()
	if slot, ok := fleet.slots[key]; ok {
		return slot
	}
	slot := newClusterSlot(key)
	fleet.slots[key] = slot
	fleet.order = append(fleet.order, key)
	return slot
}

// removeSlot drops key from the fleet once its connection is closed. The
// default slot is never removed.
func removeSlot(key string) bool {
	if key == defaultSlotKey {
		return false
	}
	fleet.mu.Lock()
	defer fleet.mu.Unlock()
	slot, ok := fleet.slots[key]
	if !ok {
		return false
	}
	slot.lock()
	empty := *slot.connPtr() == nil
	slot.unlock()
	if !empty {
		return false
	}
	delete(fleet.slots, key)
	order := fleet.order[:0]
	for _, k := range fleet.order {
		if k != key {
			order = append(order, k)
		}
	}
	fleet.order = order
	return true
}

// clusterSlots returns every registered slot in registration order.
func clusterSlots() []*clusterSlot {
	fleet.mu.RLock()
	defer fleet.mu.RUnlock()
	out := make([]*clusterSlot, 0, len(fleet.order))
	for _, key := range fleet.order {
		if slot, ok := fleet.slots[key]; ok {
			out = append(out, slot)
		}
	}
	return out
}

// ClusterSlot is a slot's public view, for the cluster listing API.
type ClusterSlot struct {
	Key      string           `json:"key"`
	Name     string           `json:"name,omitempty"`
	Current  bool             `json:"current"`
	Status   ConnectionStatus `json:"status"`
	Context  string           `json:"context,omitempty"`
	Cluster  string           `json:"cluster,omitempty"`
	Version  string           `json:"version,omitempty"`
	Admitted bool             `json:"admitted"`
}

// ListClusterSlots reports every registered slot and its published status.
func ListClusterSlots() []ClusterSlot {
	slots := clusterSlots()
	out := make([]ClusterSlot, 0, len(slots))
	for _, slot := range slots {
		slot.rlock()
		conn := *slot.connPtr()
		status := *slot.statusPtr()
		name := slot.name
		slot.runlock()
		view := ClusterSlot{
			Key:      slot.key,
			Name:     name,
			Current:  slot.isDefault(),
			Status:   status,
			Context:  status.Context,
			Cluster:  status.ClusterName,
			Admitted: conn != nil,
		}
		if conn != nil {
			view.Version = conn.serverVersion()
		}
		out = append(out, view)
	}
	return out
}

// ClusterSlotForKey reports whether a slot is registered under key.
func ClusterSlotForKey(key string) bool {
	_, ok := slotFor(key)
	return ok
}

// servingIDLocked returns this slot's serving connection ID, or "". The caller
// holds the slot's lock.
func (s *clusterSlot) servingIDLocked() string {
	conn := *s.connPtr()
	if conn == nil {
		return ""
	}
	return conn.id
}

// retireLocked detaches this slot's serving connection and returns its
// integration set to close. The caller holds the slot's lock.
func (s *clusterSlot) retireLocked() io.Closer {
	connPtr := s.connPtr()
	conn := *connPtr
	if conn == nil {
		return nil
	}
	*connPtr = nil
	if conn.done != nil {
		close(conn.done)
		conn.done = nil
	}
	if slot := conn.integrations.Swap(nil); slot != nil {
		return slot.set
	}
	return nil
}

// GetStatus returns this slot's published connection status.
func (s *clusterSlot) GetStatus() ConnectionStatus {
	s.rlock()
	defer s.runlock()
	return *s.statusPtr()
}

// ServingID returns this slot's serving connection ID, or "".
func (s *clusterSlot) ServingID() string {
	s.rlock()
	defer s.runlock()
	return s.servingIDLocked()
}

// ServingConnection returns this slot's serving connection, or nil.
func (s *clusterSlot) ServingConnection() *Connection {
	s.rlock()
	defer s.runlock()
	return *s.connPtr()
}

// Admission returns this slot's serving admission, if one is serving.
func (s *clusterSlot) Admission() (Admission, bool) {
	s.rlock()
	defer s.runlock()
	conn := *s.connPtr()
	if conn == nil {
		return Admission{}, false
	}
	return Admission{conn: conn, id: conn.id, done: conn.done, slot: s}, true
}

// retire detaches this slot's serving connection and closes its integrations.
// A connected status becomes connecting.
func (s *clusterSlot) retire() {
	s.lock()
	if *s.connPtr() == nil {
		s.unlock()
		return
	}
	set := s.retireLocked()
	status := *s.statusPtr()
	if status.State == StateConnected {
		status.State = StateConnecting
	}
	status.ConnectionID = ""
	status.APIUnreachableSince = ""
	*s.statusPtr() = status
	s.unlock()
	if set != nil {
		// A panicking member must not stop the teardown that follows retirement.
		safeReset("integrations", func() { _ = set.Close() })
	}
	notifyConnectionChange(status)
}

// closeAdmissions retires this slot for good: after it, no publication can
// admit a new connection into it.
func (s *clusterSlot) closeAdmissions() {
	s.lock()
	*s.closedPtr() = true
	s.unlock()
	s.retire()
}

// admit publishes conn as this slot's serving connection. A rejected candidate
// is closed. The returned start runs after the admission's listeners, the
// order the shared admission path has always kept.
func (s *clusterSlot) admit(operation context.Context, conn *Connection, status ConnectionStatus, build func(context.Context, *Connection) (io.Closer, func())) (bool, ConnectionStatus, bool, func()) {
	if conn == nil || operation.Err() != nil {
		conn.Close()
		return false, ConnectionStatus{}, false, nil
	}
	var set io.Closer
	var start func()
	if build != nil {
		set, start = build(operation, conn)
	}

	clientMu.RLock()
	s.lock()
	if *s.closedPtr() || *s.connPtr() != nil || (conn.slot != nil && conn.slot != s) || operation.Err() != nil {
		s.unlock()
		clientMu.RUnlock()
		if set != nil {
			safeReset("integrations", func() { _ = set.Close() })
		}
		conn.Close()
		return false, ConnectionStatus{}, false, nil
	}
	conn.integrations.Store(&integrationSlot{set: set})
	// One counter for every slot: an admission ID must never repeat across
	// clusters, or a request bound to one cluster could pass for another.
	connectionAdmissions++
	conn.id = bootNonce + "-" + strconv.FormatUint(connectionAdmissions, 10)
	conn.done = make(chan struct{})
	conn.apiUnreachableSince = time.Time{}
	*s.connPtr() = conn
	id, done := conn.id, conn.done
	status, changed := s.updateStatusLocked(status)
	s.unlock()
	clientMu.RUnlock()

	if settings := reachabilitySettings.Load(); settings != nil {
		go watchReachability(conn, id, done, *settings)
	}
	return true, status, changed, start
}

// updateStatusLocked folds the publisher-derived fields into status and stores
// it. The caller holds the slot's lock.
func (s *clusterSlot) updateStatusLocked(status ConnectionStatus) (ConnectionStatus, bool) {
	current := s.statusPtr()
	status.DisconnectedAt = outageStart(*current, status, time.Now())
	status.ConnectionID = s.servingIDLocked()
	status.APIUnreachableSince = s.apiUnreachableSinceLocked(status)
	status.AutoRetryStopped = status.State == StateDisconnected && automaticRetriesStopped()
	if *current == status {
		return status, false
	}
	*current = status

	// Owed survives a failed recovery probe with a different classification.
	switch {
	case status.State == StateConnected || status.ErrorType == switchStoppedErrorType:
		s.owed().Store(false)
	case status.State == StateDisconnected && isAuthClassification(status.ErrorType):
		s.owed().Store(true)
	}
	return status, true
}

// apiUnreachableSinceLocked is the published value of APIUnreachableSince for
// status: set only while this slot's connection is connected and flagged.
func (s *clusterSlot) apiUnreachableSinceLocked(status ConnectionStatus) string {
	conn := *s.connPtr()
	if status.State != StateConnected || conn == nil || conn.apiUnreachableSince.IsZero() {
		return ""
	}
	return conn.apiUnreachableSince.Format(time.RFC3339)
}

// setAPIUnreachable records whether admission id's API server answers, while
// that admission is still serving this slot, and republishes the status.
func (s *clusterSlot) setAPIUnreachable(id string, unreachable bool) {
	s.lock()
	conn := *s.connPtr()
	if conn == nil || conn.id != id || !conn.apiUnreachableSince.IsZero() == unreachable {
		s.unlock()
		return
	}
	if unreachable {
		conn.apiUnreachableSince = time.Now().UTC()
	} else {
		conn.apiUnreachableSince = time.Time{}
	}
	status, changed := s.updateStatusLocked(*s.statusPtr())
	s.unlock()
	// Observers only: reachability is not a lifecycle transition, so the auth
	// pipeline's connected/disconnected hooks must not run for it.
	if changed {
		notifyConnectionChange(status)
	}
}
