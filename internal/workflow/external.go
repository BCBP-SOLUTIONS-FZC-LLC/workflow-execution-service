package workflow

import (
	"encoding/json"
	"fmt"
	"slices"

	wf "go.temporal.io/sdk/workflow"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-models/v2/pkg/dsl"
)

const SignalInstanceExternalAnswer = "instance-external-answer"

// receiveAnswerVersion gates the answer of a receive step as the result the next gateway reads: a
// history from before it kept the result of the task before.
const receiveAnswerVersion = "receive-answer-result"

type externalAnswerSignal struct {
	Key       string
	Variables map[string]json.RawMessage
}

func externalWaitKeys(collab *dsl.CompiledCollaboration) map[string]bool {
	keys := map[string]bool{}
	if collab == nil {
		return keys
	}
	for _, w := range dsl.ExternalWaits(collab) {
		keys[w.Key] = true
	}
	return keys
}

func (in *interpreter) waitExternal(ctx wf.Context, key string) (ch wf.Channel, cancel func()) {
	ch = wf.NewBufferedChannel(ctx, 1)
	in.externalWaiting[key] = ch
	return ch, func() {
		if in.externalWaiting[key] == ch {
			delete(in.externalWaiting, key)
		}
	}
}

func (in *interpreter) handleExternalAnswer(ctx wf.Context, sig externalAnswerSignal) {
	logger := wf.GetLogger(ctx)
	if err := validateSignal(in.status, SignalInstanceExternalAnswer); err != nil {
		logger.Warn("dropping external answer", "key", sig.Key, "error", err)
		return
	}
	ch, ok := in.externalWaiting[sig.Key]
	if !ok {
		logger.Warn("dropping external answer: nothing is waiting there", "key", sig.Key)
		return
	}
	if err := in.mergeVariables(sig.Variables); err != nil {
		logger.Warn("dropping external answer", "key", sig.Key, "error", err)
		return
	}
	delete(in.externalWaiting, sig.Key)
	ch.Send(ctx, sig)
}

func (in *interpreter) mergeVariables(vars map[string]json.RawMessage) error {
	if len(vars) == 0 {
		return nil
	}
	current := map[string]json.RawMessage{}
	if in.contextJSON != "" {
		if err := json.Unmarshal([]byte(in.contextJSON), &current); err != nil {
			return fmt.Errorf("workflow: parsing context_json: %w", err)
		}
	}
	if current == nil {
		current = map[string]json.RawMessage{}
	}
	for k, v := range vars {
		current[k] = v
	}
	merged, err := json.Marshal(current)
	if err != nil {
		return fmt.Errorf("workflow: marshaling context_json: %w", err)
	}
	in.contextJSON = string(merged)
	return nil
}

func (in *interpreter) mergeResult(resultJSON string) error {
	if resultJSON == "" {
		return nil
	}
	var vars map[string]json.RawMessage
	if err := json.Unmarshal([]byte(resultJSON), &vars); err != nil {
		return nil //nolint:nilerr // a result that is not a JSON object adds no variables
	}
	return in.mergeVariables(vars)
}

func (in *interpreter) registerWaitingExternalQuery(ctx wf.Context) error {
	err := wf.SetQueryHandler(ctx, QueryWaitingExternal, func() ([]string, error) {
		keys := make([]string, 0, len(in.externalWaiting))
		for k := range in.externalWaiting {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		return keys, nil
	})
	if err != nil {
		return fmt.Errorf("workflow: registering %s query handler: %w", QueryWaitingExternal, err)
	}
	return nil
}

// receive waits for the step's message and returns the variables of an outside answer as a result,
// empty when there are none (execution LLD §2.5).
func (in *interpreter) receive(ctx wf.Context, nodeKey domain.NodeKey, messageName string) (string, error) {
	// A history from before live-node-set keeps the receive that a cancel does not wake.
	wakesOnCancel := in.liveNodeSetOn(ctx)
	if in.external[string(nodeKey)] {
		ch, cancel := in.waitExternal(ctx, string(nodeKey))
		defer cancel()
		var answer externalAnswerSignal
		if wakesOnCancel {
			if !receiveUnlessCancelled(ctx, ch, &answer) {
				return "", errStageAbandoned
			}
		} else {
			ch.Receive(ctx, &answer)
		}
		return answerResult(ctx, answer.Variables)
	}
	if !wakesOnCancel {
		in.msgBuf.Receive(ctx, messageName)
		return "", nil
	}
	ch, cancel := in.msgBuf.waitChannel(ctx, messageName)
	defer cancel()
	var node domain.NodeKey
	if !receiveUnlessCancelled(ctx, ch, &node) {
		in.msgBuf.putBack(messageName, node)
		return "", errStageAbandoned
	}
	return "", nil
}

// receiveUnlessCancelled reports whether the value arrived. A cancel wins over an arrived value, also
// when both are ready: the route that cancelled the wait rewinds the step, so the value belongs to a
// visit that no longer exists. The caller's deferred cancel ends the registration of the wait. A value
// that arrived and lost to the cancel stays in into, so a message can go back to the buffer.
func receiveUnlessCancelled(ctx wf.Context, ch wf.Channel, into any) bool {
	if ctx.Err() != nil {
		ch.ReceiveAsync(into)
		return false
	}
	arrived := false
	sel := wf.NewSelector(ctx)
	sel.AddReceive(ch, func(c wf.ReceiveChannel, more bool) {
		c.Receive(ctx, into)
		arrived = true
	})
	sel.AddReceive(ctx.Done(), func(c wf.ReceiveChannel, more bool) {})
	sel.Select(ctx)
	if !arrived {
		ch.ReceiveAsync(into)
	}
	return arrived && ctx.Err() == nil
}

func answerResult(ctx wf.Context, vars map[string]json.RawMessage) (string, error) {
	if wf.GetVersion(ctx, receiveAnswerVersion, wf.DefaultVersion, 1) == wf.DefaultVersion || len(vars) == 0 {
		return "", nil
	}
	result, err := json.Marshal(vars)
	if err != nil {
		return "", fmt.Errorf("workflow: marshaling the answer's variables: %w", err)
	}
	return string(result), nil
}

func (in *interpreter) addMessageBoundary(ctx wf.Context, sel wf.Selector, host string, m dsl.MessagePath, onFire func(boundaryFire)) (cancel func(), err error) {
	key := dsl.BoundaryWaitKey(host, m.BoundaryID)
	if m.BoundaryID != "" && in.external[key] {
		ch, cancelWait := in.waitExternal(ctx, key)
		sel.AddReceive(ch, func(c wf.ReceiveChannel, more bool) {
			c.Receive(ctx, nil)
			onFire(boundaryFire{Kind: "message", Interrupting: m.Interrupting, TargetDept: m.TargetDept})
		})
		return cancelWait, nil
	}
	return addMessageCase(ctx, sel, in.msgBuf, m.MessageName, m.Interrupting, m.TargetDept, onFire)
}
