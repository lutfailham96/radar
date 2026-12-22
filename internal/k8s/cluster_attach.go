package k8s

import (
	"context"
	"fmt"
	"log"
	"time"
)

// AttachCluster builds a connection for a kubeconfig context and serves it in
// its own cluster slot, alongside the default slot. Nothing is torn down: the
// active cluster keeps serving while the new one initializes.
//
// The slot is keyed by key, which requests then select with the cluster header.
// Attaching a key that is already serving replaces nothing and fails, so a
// caller retries or detaches first.
func AttachCluster(ctx context.Context, key, contextName string) error {
	if key == "" {
		return fmt.Errorf("cluster key is required")
	}
	if IsInCluster() {
		return fmt.Errorf("cannot attach a cluster when running in-cluster")
	}
	if _, exists := slotFor(key); exists {
		return fmt.Errorf("cluster %q is already attached", key)
	}
	slot := registerSlot(key)
	slot.mu.Lock()
	slot.name = contextName
	slot.mu.Unlock()

	prepared, err := prepareContext(contextName)
	if err != nil {
		removeSlot(key)
		return fmt.Errorf("prepare cluster %q: %w", key, err)
	}
	build := newSlotCandidate(slot, prepared, savedNamespaceScopePreference(contextName))
	slot.setInstalled(build)

	operation := ctx
	if operation == nil {
		operation = context.Background()
	}
	initCtx, cancel := context.WithTimeout(operation, ContextSwitchTimeout)
	defer cancel()

	progress := func(message string) { log.Printf("[fleet] %s: %s", key, message) }
	if err := build.initAllSubsystems(initCtx, progress, 0, nil); err != nil {
		build.Close()
		slot.setInstalled(nil)
		removeSlot(key)
		return fmt.Errorf("initialize cluster %q: %w", key, err)
	}
	status := ConnectionStatus{State: StateConnected, Context: build.ContextName(), ClusterName: build.ClusterName()}
	if ok, published, _, start := slot.admit(operation, build, status, buildIntegrations); !ok {
		slot.setInstalled(nil)
		removeSlot(key)
		return fmt.Errorf("admit cluster %q: %w", key, context.Canceled)
	} else {
		if start != nil {
			start()
		}
		log.Printf("[fleet] cluster %q attached (%s, %s)", key, published.Context, published.ClusterName)
	}
	return nil
}

// newSlotCandidate builds a connection for prepared clients inside slot. Unlike
// installPreparedContext it leaves the default slot's context state alone.
func newSlotCandidate(slot *clusterSlot, p *preparedContext, scopeOverride string) *Connection {
	conn := &Connection{
		config:           p.config,
		clients:          p.clients,
		contextName:      p.name,
		contextBinding:   slotContextBinding(p),
		clusterName:      p.kubeContext.Cluster,
		contextNamespace: p.kubeContext.Namespace,
		scopeOverride:    scopeOverride,
		slot:             slot,
	}
	return conn
}

// slotContextBinding resolves a prepared context's source binding under the
// client lock, matching what installPreparedContext records for the default
// slot.
func slotContextBinding(p *preparedContext) string {
	clientMu.RLock()
	defer clientMu.RUnlock()
	return sourceSafetyBindingLocked(p.sourceFile, p.inFileName)
}

// DetachCluster retires a fleet slot and closes its connection. The default
// slot is the active cluster and is not detached here.
func DetachCluster(key string) error {
	if key == defaultSlotKey {
		return fmt.Errorf("the active cluster is switched, not detached")
	}
	slot, ok := slotFor(key)
	if !ok {
		return ErrUnknownClusterSlot
	}
	slot.closeAdmissions()
	conn := slot.ServingConnection()
	if conn == nil {
		// closeAdmissions retired it; the candidate may still be installed.
		conn = slot.installedConn()
	}
	slot.setInstalled(nil)
	if conn != nil {
		conn.Close()
	}
	removeSlot(key)
	return nil
}

// AttachedClusters reports the keys of every fleet slot, excluding the default
// slot that serves the active kubeconfig context.
func AttachedClusters() []string {
	slots := clusterSlots()
	out := make([]string, 0, len(slots))
	for _, slot := range slots {
		if slot.isDefault() {
			continue
		}
		out = append(out, slot.key)
	}
	return out
}

// WaitForSlotConnected waits until the slot is serving a connected connection,
// or the context ends. It exists for callers that attach a cluster and need to
// report readiness.
func WaitForSlotConnected(ctx context.Context, key string) error {
	slot, ok := slotFor(key)
	if !ok {
		return ErrUnknownClusterSlot
	}
	for {
		if slot.GetStatus().State == StateConnected && slot.ServingID() != "" {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}
