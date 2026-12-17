package workflow

import (
	"fmt"
	"slices"
	"sort"

	wf "go.temporal.io/sdk/workflow"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-models/v2/pkg/dsl"
)

// liveNodeSetVersion gates the column of every live node (execution LLD §4.1): a history from before it
// wrote one node per call and never took the write lock or flushed at a branch's end.
const liveNodeSetVersion = "live-node-set"

func (in *interpreter) liveNodeSetOn(ctx wf.Context) bool {
	return wf.GetVersion(ctx, liveNodeSetVersion, wf.DefaultVersion, 1) != wf.DefaultVersion
}

// liveNodes lists the nodes the instance is at: task stages with an open task and receive waits, in key
// order. A department held for a force-back's rerun is a saved branch, which lives in saved_node_keys only.
func (in *interpreter) liveNodes() []domain.NodeKey {
	set := map[domain.NodeKey]bool{}
	for key := range in.pending {
		set[key.Node] = true
	}
	for key, n := range in.receiving {
		if n > 0 {
			set[key] = true
		}
	}
	keys := make([]domain.NodeKey, 0, len(set))
	for key := range set {
		if _, saved := in.pauseGates[deptFromNodeKey(key)]; !saved {
			keys = append(keys, key)
		}
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	return keys
}

// receivingIn lists the receive waits of departments the steps run.
func (in *interpreter) receivingIn(steps []dsl.ExecutionStep) []domain.NodeKey {
	var keys []domain.NodeKey
	for key, n := range in.receiving {
		if n > 0 && stepsRun(steps, deptFromNodeKey(key)) {
			keys = append(keys, key)
		}
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	return keys
}

func (in *interpreter) allReceiving() []domain.NodeKey {
	var keys []domain.NodeKey
	for key, n := range in.receiving {
		if n > 0 {
			keys = append(keys, key)
		}
	}
	return keys
}

// writeLiveNodes writes the column: the live nodes, the added ones, less the dropped ones. The set is read after
// the write lock is taken and the lock is held across the activity, so the writes of concurrent branches run one
// after another and the last write is always the newest set. Before liveNodeSetVersion it wrote the added node alone.
func (in *interpreter) writeLiveNodes(ctx wf.Context, add, drop []domain.NodeKey) error {
	if !in.liveNodeSetOn(ctx) {
		return updateInstanceNodes(ctx, port.UpdateInstanceNodesInput{
			InstanceID: in.instanceID, TenantID: in.tenantID, NodeKeys: add,
		})
	}
	if in.nodeWrite == nil {
		in.nodeWrite = wf.NewMutex(ctx)
	}
	if err := in.nodeWrite.Lock(ctx); err != nil {
		return fmt.Errorf("workflow: waiting to write current_node_keys: %w", err)
	}
	defer in.nodeWrite.Unlock()
	return in.writeSet(ctx, in.setOf(add, drop))
}

func (in *interpreter) setOf(add, drop []domain.NodeKey) []domain.NodeKey {
	set := slices.DeleteFunc(in.liveNodes(), func(k domain.NodeKey) bool { return slices.Contains(drop, k) })
	for _, k := range add {
		if !slices.Contains(set, k) {
			set = append(set, k)
		}
	}
	sort.Slice(set, func(i, j int) bool { return set[i] < set[j] })
	return set
}

func (in *interpreter) writeSet(ctx wf.Context, set []domain.NodeKey) error {
	if err := updateInstanceNodes(ctx, port.UpdateInstanceNodesInput{
		InstanceID: in.instanceID, TenantID: in.tenantID, NodeKeys: set,
	}); err != nil {
		return err
	}
	in.writtenNodes = set
	return nil
}

// flushLiveNodes brings the column up to date when a branch ends: a node that ends with no following entry, as a
// branch waiting at a join does, is otherwise left in the column until some branch enters a node.
func (in *interpreter) flushLiveNodes(ctx wf.Context) {
	if ctx.Err() != nil || !in.liveNodeSetOn(ctx) {
		return
	}
	if in.nodeWrite == nil {
		in.nodeWrite = wf.NewMutex(ctx)
	}
	if in.nodeWrite.Lock(ctx) != nil {
		return
	}
	defer in.nodeWrite.Unlock()
	set := in.setOf(nil, nil)
	if slices.Equal(set, in.writtenNodes) {
		return
	}
	if err := in.writeSet(ctx, set); err != nil && ctx.Err() == nil {
		wf.GetLogger(ctx).Warn("current_node_keys: the write at a branch's end was refused", "tenant_id", in.tenantID, "instance_id", in.instanceID, "error", err)
	}
}
