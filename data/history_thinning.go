package data

import "time"

// thinnedHistory is evaluated on the current transaction state, never a cached
// ranking plan. Protected snapshots participate in representative selection but
// their protection is independent of this optional history preference.
func thinnedHistory(st *storeState, now time.Time) map[SnapshotID]bool {
	preferred := map[SnapshotID]bool{}
	type bucket struct {
		address string
		start   time.Time
	}
	representatives := map[bucket]*storedSnapshot{}
	for id, snapshot := range st.Snapshots {
		address := snapshot.Info.Address
		policy := st.Definitions[definitionKey(address.Namespace, address.PipelineID)].Retention.Snapshots.Thinning
		if policy.Interval <= 0 {
			continue
		}
		created := snapshot.Info.CreatedAt.UTC()
		if !created.Before(now.Add(-policy.Recent)) {
			preferred[id] = true
		}
		// Time.Truncate anchors intervals at 0001-01-01T00:00:00Z. Unlike
		// UnixNano arithmetic it also handles times before 1678 or after 2262.
		key := bucket{addressKey(address), created.Truncate(policy.Interval)}
		old := representatives[key]
		if old == nil || created.After(old.Info.CreatedAt) || created.Equal(old.Info.CreatedAt) && id < old.Info.ID {
			representatives[key] = snapshot
		}
	}
	for _, snapshot := range representatives {
		preferred[snapshot.Info.ID] = true
	}
	return preferred
}
