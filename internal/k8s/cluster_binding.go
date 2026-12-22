package k8s

import "context"

// BindClusterSlot pins ctx to the serving connection of one fleet slot, the
// per-request counterpart of CaptureConnection for a cluster chosen by the
// caller (the X-Radar-Cluster header).
//
// Reads resolved through BoundOrCurrent then run against that slot's
// connection and caches; the admission keeps its ID so StillBound and
// APIUnreachable stay slot-local.
func BindClusterSlot(ctx context.Context, key string) (context.Context, error) {
	a, err := CaptureSlotConnection(key)
	if err != nil {
		return ctx, err
	}
	return a.Bind(ctx), nil
}

// ClusterSlotFrom reports the slot a bound context belongs to: the cluster
// key, or "" for the default slot and for an unbound context.
func ClusterSlotFrom(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	a, ok := ctx.Value(connectionKey{}).(Admission)
	if !ok || a.conn == nil {
		return ""
	}
	if slot := slotOf(a.conn); slot != nil {
		return slot.key
	}
	return ""
}
