package workflow

import (
	"time"

	wf "go.temporal.io/sdk/workflow"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/execution-service/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/workflow-models/v2/pkg/dsl"
)

type ExecuteInput struct {
	TenantID    string
	InstanceID  string
	VersionID   string
	ContextJSON string
	OverrideMap map[string]string
	BaseDate    *time.Time
}

type ExecuteOutput struct {
	Status domain.InstanceStatus
}

type stepOutcome struct {
	LastNode   domain.NodeKey
	LastResult string
	Terminated bool
}

type branchOutcome struct {
	Key      string
	DeptID   string
	LastNode domain.NodeKey
	Steps    []dsl.ExecutionStep
	Err      error

	Terminated bool
}

type nodeVisitKey struct {
	Node  domain.NodeKey
	Visit int64
}

type interpreter struct {
	tenantID   string
	instanceID string
	collab     *dsl.CompiledCollaboration

	history *nodeHistory
	msgBuf  *messageBuffer

	admin       wf.Channel
	baseAdmin   wf.Channel
	forkEntries []domain.NodeKey
	routing     bool

	// openTaskStages counts task stages that have not returned yet, so a run
	// that ends can wait for the cleanup of the ones it abandoned.
	openTaskStages int

	external        map[string]bool
	externalWaiting map[string]wf.Channel

	contextJSON string

	overrideMap map[string]string

	pending map[nodeVisitKey]wf.Channel

	// receiving counts the receive waits per node. nodeWrite serialises the writes of the column of live nodes and
	// writtenNodes is the set the last of them wrote.
	receiving    map[domain.NodeKey]int
	nodeWrite    wf.Mutex
	writtenNodes []domain.NodeKey

	pendingSignals map[nodeVisitKey]stageTransitionSignal
	heldResults    []heldResult

	taskVisits map[domain.NodeKey]int64

	taskAssignees map[string]assigneeNote

	deferredTasks map[string]bool
	// reopenedBy maps a department to the deferred task that sent the instance back to it; the next task created there carries it.
	reopenedBy  map[string]string
	deferCh     map[string]wf.Channel
	deferEarly  map[string]bool
	stageExited map[string]bool

	pauseGates map[string]*pauseGate

	statusRestorePending bool
	finishing            bool
	settleLock           wf.Channel

	status         domain.InstanceStatus
	pauseInitiator string

	pauseHeld          bool
	pauseSignal        adminSignal
	degradedKeepsPause bool
	parks              []*park
	gateways           []*gateway

	parallelDepth int

	baseDate        *time.Time
	openSchedules   map[string]*openSchedule
	scheduleCatchUp wf.Channel
}

// openSchedule is an open task's compiled dates, the base date its stored dates and SLA timers
// were resolved from, and the channel that re-arms the timers after a base-date move.
type openSchedule struct {
	dueDate      string
	followUpDate string
	base         *time.Time
	rearm        wf.Channel
}

// catchUpChannel asks the signal router to move the schedules a base-date move left behind.
func (in *interpreter) catchUpChannel(ctx wf.Context) wf.Channel {
	if in.scheduleCatchUp == nil {
		in.scheduleCatchUp = wf.NewBufferedChannel(ctx, 1)
	}
	return in.scheduleCatchUp
}

func (s *openSchedule) relative() bool {
	_, dueRelative, dueErr := domain.ResolveScheduleDate(s.dueDate, nil)
	_, followUpRelative, followUpErr := domain.ResolveScheduleDate(s.followUpDate, nil)
	return dueErr == nil && followUpErr == nil && (dueRelative || followUpRelative)
}

// behind reports a relative schedule resolved from another base date than the instance's.
func (s *openSchedule) behind(base *time.Time) bool {
	if base == nil || !s.relative() {
		return false
	}
	return s.base == nil || !s.base.Equal(*base)
}

func newInterpreter(tenantID, instanceID, initialContextJSON string, collab *dsl.CompiledCollaboration, overrideMap map[string]string) *interpreter {
	return &interpreter{
		tenantID:        tenantID,
		instanceID:      instanceID,
		collab:          collab,
		history:         newNodeHistory(),
		msgBuf:          newMessageBuffer(),
		external:        externalWaitKeys(collab),
		externalWaiting: make(map[string]wf.Channel),
		contextJSON:     initialContextJSON,
		overrideMap:     overrideMap,
		pending:         make(map[nodeVisitKey]wf.Channel),
		receiving:       make(map[domain.NodeKey]int),
		pendingSignals:  make(map[nodeVisitKey]stageTransitionSignal),
		taskVisits:      make(map[domain.NodeKey]int64),
		taskAssignees:   make(map[string]assigneeNote),
		deferredTasks:   make(map[string]bool),
		reopenedBy:      make(map[string]string),
		deferCh:         make(map[string]wf.Channel),
		deferEarly:      make(map[string]bool),
		stageExited:     make(map[string]bool),
		pauseGates:      make(map[string]*pauseGate),
		openSchedules:   make(map[string]*openSchedule),
		status:          domain.InstanceStatusRunning,
	}
}

// pauseGate holds a department's branches at their next step. Overlapping
// forks (an inner and an outer rerun) each hold it once; it opens, for every
// branch waiting at it, when the last holder resumes.
type pauseGate struct {
	open  wf.Channel
	holds int
}

// checkPaused waits at the department's pause gate, if one is held. A run that
// is cancelled while it waits ends as abandoned, so the stage that follows never
// runs under a cancelled context.
func (in *interpreter) checkPaused(ctx wf.Context, deptID string) error {
	gate, ok := in.pauseGates[deptID]
	if !ok {
		return nil
	}
	sel := wf.NewSelector(ctx)
	sel.AddReceive(gate.open, func(c wf.ReceiveChannel, more bool) { c.Receive(ctx, nil) })
	sel.AddReceive(ctx.Done(), func(c wf.ReceiveChannel, more bool) {})
	sel.Select(ctx)
	if ctx.Err() != nil {
		return errStageAbandoned
	}
	return nil
}

func (in *interpreter) awaitResumed(ctx wf.Context) error {
	notPaused := func() bool { return in.status != domain.InstanceStatusPaused }
	if err := wf.Await(ctx, notPaused); err != nil {
		return errStageAbandoned
	}
	return nil
}

func (in *interpreter) pauseDept(ctx wf.Context, deptID string) {
	gate, ok := in.pauseGates[deptID]
	if !ok {
		gate = &pauseGate{open: wf.NewChannel(ctx)}
		in.pauseGates[deptID] = gate
	}
	gate.holds++
}

func (in *interpreter) resumeDept(deptID string) {
	gate, ok := in.pauseGates[deptID]
	if !ok {
		return
	}
	if gate.holds--; gate.holds > 0 {
		return
	}
	delete(in.pauseGates, deptID)
	gate.open.Close()
}
