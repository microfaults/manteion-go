// Package orchestrator drives experiment execution on the phase-first
// (epoch-2) model: experiments → experiment_phases → phase_workflows.
//
// The phase is the FSM unit (pending → running ⇄ paused → completed |
// failed | skipped). Race safety rests on three primitives ported from the
// legacy run FSM (commits e81fdb0, 5153d5f):
//
//  1. compare-and-swap status transitions in SQL (store.TransitionPhase /
//     TransitionExperiment) — exactly one of N racing callers wins;
//  2. a per-experiment lock serializing the phase scheduler
//     (advanceExperiment) so concurrent phase completions can't double-start;
//  3. a single terminal path (finishPhase, runner.go) whose CAS winner runs
//     the side effects that must happen once — verdict, generation bump,
//     harvest, rollup — exactly once; the idempotent teardown (poller, zeus
//     load) and the read-only fidelity pull run just before the CAS, while the
//     phase still holds its status, and the winner sweeps the load again after
//     it (claims.go).
//
// Experiment-level pause is DERIVED state: the experiment_status enum has no
// 'paused' label (phase_status does, deliberately). PauseExperiment pauses
// the running phase(s) and leaves the experiment 'running'; a paused phase
// blocks the scheduler, which is what makes the pause stick.
package orchestrator

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"manteion-go/internal/atrocontrol"
	"manteion-go/internal/cachestore"
	"manteion-go/internal/desired"
	"manteion-go/internal/model"
	"manteion-go/internal/promql"
	"manteion-go/internal/store"
	"manteion-go/internal/zeus"
)

// Orchestrator drives experiment execution: starting/stopping phases,
// writing the desired state they imply (replay-set artifacts, generation
// bumps) and waiting for the SDK fleet to converge on it, supervising zeus
// attacks, harvesting results, and updating phase status as the experiment
// progresses.
type Orchestrator struct {
	experiments *store.ExperimentRepo
	rules       *store.RuleRepo
	faults      *store.FaultRepo
	workloads   *store.WorkloadRepo
	workflows   *store.WorkflowRepo
	controller  *atrocontrol.Controller
	prom        *promql.Client // reserved for metric-driven transitions (see policy-engine freeze decision)
	zeusClient  *zeus.Client
	cacheStore  *cachestore.Store
	faultEvents *store.PhaseFaultEventRepo
	artifacts   *store.ReplayArtifactRepo // replay sets assigned to frozen (phase, service) pairs
	generations *desired.Generations      // per-service desired-state generations, bumped on phase transitions
	logger      *slog.Logger

	maxPollDuration time.Duration
	pollInterval    time.Duration
	pollGrace       time.Duration // added to the phase duration for the poller's safety-net deadline
	autoComplete    bool          // auto-complete driver-less phases (off in FSM unit tests)

	// Drain barrier (MANT-2). drainTimeout bounds the wait for every expected
	// SDK to flush + drain-report; drainPollInterval is how often the gate
	// re-checks. allowDegradedBaseline lets an isolation phase start from a
	// degraded recording (MANTEION_ALLOW_DEGRADED_BASELINE).
	drainTimeout          time.Duration
	drainPollInterval     time.Duration
	allowDegradedBaseline bool

	// Convergence barrier (contract §4). convergeTimeout bounds how long a
	// phase entry waits for the fleet to observe its bump (fatal) and an exit
	// or drain waits (logged); convergePollInterval is how often the barrier
	// re-reads the observed state.
	convergeTimeout      time.Duration
	convergePollInterval time.Duration

	// reconcileBudget bounds how long Recover keeps asking zeus about one
	// workflow run that it does not answer for (reconcileOneRun).
	reconcileBudget time.Duration

	// zeusDatasetID is the dataset a workflow run binds to when its
	// phase_workflows row carries no dataset_id of its own
	// (MANTEION_ZEUS_DATASET_ID). Empty means "no dataset", which zeus
	// accepts by staging an EMPTY pool map — so a workflow whose DSL
	// templates {{data.*}} would drive traffic with unresolved pool
	// references instead of failing loudly. Set it whenever the workflow
	// declares a data_schema.
	zeusDatasetID string

	mu         sync.Mutex
	running    map[string]context.CancelFunc // phase ID → poller cancel
	expLocks   map[string]*sync.Mutex        // experiment ID → scheduler serializer
	phaseLocks map[string]*sync.Mutex        // phase ID → status CAS + claim serializer (claims.go)
	claims     map[string]claimToken         // phase ID → the current entry's claim (claims.go)
	claimSeq   claimToken                    // the last claim token issued
}

// New constructs an Orchestrator.
func New(
	experiments *store.ExperimentRepo,
	rules *store.RuleRepo,
	faults *store.FaultRepo,
	workloads *store.WorkloadRepo,
	workflows *store.WorkflowRepo,
	controller *atrocontrol.Controller,
	prom *promql.Client,
	zeusClient *zeus.Client,
	cs *cachestore.Store,
	faultEvents *store.PhaseFaultEventRepo,
	artifacts *store.ReplayArtifactRepo,
	gens *desired.Generations,
	logger *slog.Logger,
) *Orchestrator {
	return &Orchestrator{
		experiments:          experiments,
		rules:                rules,
		faults:               faults,
		workloads:            workloads,
		workflows:            workflows,
		controller:           controller,
		prom:                 prom,
		zeusClient:           zeusClient,
		cacheStore:           cs,
		faultEvents:          faultEvents,
		artifacts:            artifacts,
		generations:          gens,
		logger:               logger,
		maxPollDuration:      defaultMaxPollDuration,
		pollInterval:         defaultZeusPollInterval,
		pollGrace:            defaultPollGrace,
		autoComplete:         true,
		drainTimeout:         30 * time.Second,
		drainPollInterval:    200 * time.Millisecond,
		convergeTimeout:      defaultConvergeTimeout,
		convergePollInterval: defaultConvergePollInterval,
		reconcileBudget:      defaultReconcileBudget,
		running:              make(map[string]context.CancelFunc),
		expLocks:             make(map[string]*sync.Mutex),
		phaseLocks:           make(map[string]*sync.Mutex),
		claims:               make(map[string]claimToken),
	}
}

// WithDrainTimeout overrides the recording-phase drain barrier's bound
// (MANTEION_DRAIN_TIMEOUT; must be ≥ 3× the SDK poll interval + flush time).
func (o *Orchestrator) WithDrainTimeout(d time.Duration) { o.drainTimeout = d }

// WithDrainPollInterval overrides how often the drain gate re-checks (test seam).
func (o *Orchestrator) WithDrainPollInterval(d time.Duration) { o.drainPollInterval = d }

// WithConvergeTimeout overrides how long a phase transition waits for the
// fleet to converge on its bump (MANTEION_CONVERGE_TIMEOUT, default 30s): fatal
// at entry and resume, logged at exit and drain.
func (o *Orchestrator) WithConvergeTimeout(d time.Duration) { o.convergeTimeout = d }

// WithConvergePollInterval overrides how often the convergence barrier
// re-reads the fleet's observed state (test seam; default 500ms). Zero or less
// keeps the default: the barrier must never spin.
func (o *Orchestrator) WithConvergePollInterval(d time.Duration) {
	if d <= 0 {
		d = defaultConvergePollInterval
	}
	o.convergePollInterval = d
}

// WithReconcileBudget overrides how long the whole of Recover keeps asking
// zeus about workflow runs while zeus does not answer (default 20s): one
// deadline, set when Recover starts, shared by every run it checks. Each call
// is bounded by 5s, with backoff 1, 2, 4, 8s between a run's calls; a run
// reached after the deadline is handed to its poller unchecked. Zero or less
// keeps the default.
func (o *Orchestrator) WithReconcileBudget(d time.Duration) {
	if d <= 0 {
		d = defaultReconcileBudget
	}
	o.reconcileBudget = d
}

// WithAllowDegradedBaseline lets isolation phases start from a degraded
// recording (MANTEION_ALLOW_DEGRADED_BASELINE).
func (o *Orchestrator) WithAllowDegradedBaseline(v bool) { o.allowDegradedBaseline = v }

// WithZeusDatasetID sets the fallback zeus dataset for workflow runs whose
// phase_workflows row has no dataset_id (MANTEION_ZEUS_DATASET_ID). One or
// the other is required for workflows that declare a
// data_schema: zeus skips dataset validation when the id is empty and stages
// an empty pool map, which silently yields unresolved {{data.*}} traffic.
func (o *Orchestrator) WithZeusDatasetID(v string) { o.zeusDatasetID = v }

// WithMaxPollDuration overrides the default Zeus poll timeout.
func (o *Orchestrator) WithMaxPollDuration(d time.Duration) {
	o.maxPollDuration = d
}

// WithPollInterval overrides the Zeus poll tick (test seam).
func (o *Orchestrator) WithPollInterval(d time.Duration) {
	o.pollInterval = d
}

// WithPollGrace overrides how far past the configured load duration the
// poller's safety-net deadline sits (test seam; production keeps
// defaultPollGrace).
func (o *Orchestrator) WithPollGrace(d time.Duration) {
	o.pollGrace = d
}

// experimentLock returns the per-experiment mutex that serializes
// advanceExperiment so concurrent phase completions can't race the
// scheduler on a stale snapshot.
func (o *Orchestrator) experimentLock(experimentID string) *sync.Mutex {
	o.mu.Lock()
	defer o.mu.Unlock()
	lk, ok := o.expLocks[experimentID]
	if !ok {
		lk = &sync.Mutex{}
		o.expLocks[experimentID] = lk
	}
	return lk
}

// experimentStatus re-reads an experiment's status after a lost CAS race, ""
// when the row cannot be read.
func (o *Orchestrator) experimentStatus(ctx context.Context, experimentID string) string {
	exp, err := o.experiments.Get(ctx, experimentID)
	if err != nil {
		return ""
	}
	return exp.Status
}

func notPlanned(experimentID, current string) error {
	return invalidState("experiment", experimentID, current, "planned",
		fmt.Sprintf("orchestrator: experiment %q is not planned", experimentID))
}

func notRunning(experimentID, current string) error {
	return invalidState("experiment", experimentID, current, "running",
		fmt.Sprintf("orchestrator: experiment %q is not running (status=%s)", experimentID, current))
}

// StartExperiment transitions an experiment from "planned" to "running" and
// starts its first pending phase via the scheduler. An unknown id is
// store.ErrNotFound, a non-planned experiment *ErrInvalidState, a plan
// without phases ErrValidation, and an admission refusal *ErrServiceOverlap.
func (o *Orchestrator) StartExperiment(ctx context.Context, experimentID string) error {
	// Load first so an unknown id is ErrNotFound (not "no phases") and a
	// non-planned experiment is refused before admission control runs; the
	// CAS below remains the authoritative claim.
	exp, err := o.experiments.Get(ctx, experimentID)
	if err != nil {
		return fmt.Errorf("orchestrator: load experiment: %w", err)
	}
	if exp.Status != "planned" {
		return notPlanned(experimentID, exp.Status)
	}
	phases, err := o.experiments.ListPhasesForExperiment(ctx, experimentID)
	if err != nil {
		return fmt.Errorf("orchestrator: list phases: %w", err)
	}
	if len(phases) == 0 {
		return validationError(errors.New("orchestrator: experiment has no phases"))
	}

	// Admission control (MANT-5): refuse a service footprint that overlaps a
	// running experiment, so two experiments never fight over a service
	// (INV-5). Checked before the claim so a rejected start leaves the
	// experiment planned. Deliberately NOT overridable: the SDK holds one
	// replay set, one preload staging slot, and one freeze delay source per
	// instance, so shared-service concurrency doesn't degrade -- it silently
	// serves one experiment the other's data. Disjoint-footprint experiments
	// already pass this check without any flag.
	if err := o.checkServiceOverlap(ctx, experimentID); err != nil {
		return err
	}
	// Every user-authored cache-box rule keys like its service's freeze
	// (MANT-4(d)); refused before the claim, so the experiment stays planned.
	if err := o.checkCacheBoxRuleAgreement(ctx, experimentID); err != nil {
		return err
	}

	// Atomically claim planned → running so two concurrent starts can't both
	// walk the scheduler believing they own the kickoff.
	claimed, err := o.experiments.TransitionExperiment(ctx, experimentID, "running", "planned")
	if err != nil {
		return fmt.Errorf("orchestrator: claim experiment: %w", err)
	}
	if !claimed {
		// A concurrent start won the claim; report whatever status it left.
		return notPlanned(experimentID, o.experimentStatus(ctx, experimentID))
	}

	o.advanceExperiment(ctx, experimentID)
	o.logger.Info("orchestrator: experiment started",
		"experiment_id", experimentID, "phases", len(phases))
	return nil
}

// PauseExperiment pauses a running experiment by pausing its running
// phase(s). The experiment row stays 'running' (the status enum has no
// 'paused'); the paused phase gates the scheduler, which is what halts
// progression. Returns an error when nothing was pausable.
func (o *Orchestrator) PauseExperiment(ctx context.Context, experimentID string) error {
	lk := o.experimentLock(experimentID)
	lk.Lock()
	defer lk.Unlock()

	exp, err := o.experiments.Get(ctx, experimentID)
	if err != nil {
		return err
	}
	if exp.Status != "running" {
		return notRunning(experimentID, exp.Status)
	}

	phases, err := o.experiments.ListPhasesForExperiment(ctx, experimentID)
	if err != nil {
		return fmt.Errorf("orchestrator: list phases: %w", err)
	}
	paused := 0
	for _, p := range phases {
		if p.Status != "running" {
			continue
		}
		if err := o.PausePhase(ctx, p.ID); err != nil {
			o.logger.Warn("orchestrator: pause experiment: pause phase failed",
				"phase_id", p.ID, "error", err)
			continue
		}
		paused++
	}
	if paused == 0 {
		return invalidState("experiment", experimentID, exp.Status, "running phase",
			fmt.Sprintf("orchestrator: experiment %q has no running phase to pause", experimentID))
	}
	o.logger.Info("orchestrator: experiment paused", "experiment_id", experimentID)
	return nil
}

// ResumeExperiment resumes a paused experiment: every paused phase is
// restarted (its services bumped back onto the phase's desired state and the
// fleet waited on, attacks re-launched, poller respawned), then the scheduler
// re-walks in case the experiment stalled between phases. When no phase
// resumes, the first resume failure is returned (a phase whose fleet did not
// converge stays paused).
func (o *Orchestrator) ResumeExperiment(ctx context.Context, experimentID string) error {
	lk := o.experimentLock(experimentID)
	lk.Lock()

	exp, err := o.experiments.Get(ctx, experimentID)
	if err != nil {
		lk.Unlock()
		return err
	}
	if exp.Status != "running" {
		lk.Unlock()
		return notRunning(experimentID, exp.Status)
	}

	phases, err := o.experiments.ListPhasesForExperiment(ctx, experimentID)
	if err != nil {
		lk.Unlock()
		return fmt.Errorf("orchestrator: list phases: %w", err)
	}
	resumed := 0
	var resumeErr error // the first phase resume that failed
	for _, p := range phases {
		if p.Status != "paused" {
			continue
		}
		if err := o.StartPhase(ctx, p.ID); err != nil {
			o.logger.Warn("orchestrator: resume experiment: resume phase failed",
				"phase_id", p.ID, "error", err)
			if resumeErr == nil {
				resumeErr = err
			}
			continue
		}
		resumed++
	}
	if resumed == 0 {
		lk.Unlock()
		if resumeErr != nil {
			return resumeErr
		}
		return invalidState("experiment", experimentID, exp.Status, "paused phase",
			fmt.Sprintf("orchestrator: experiment %q has no paused phase to resume", experimentID))
	}
	o.logger.Info("orchestrator: experiment resumed", "experiment_id", experimentID)
	lk.Unlock()

	// Re-walk the scheduler (acquires the lock itself) to heal any stall.
	o.advanceExperiment(ctx, experimentID)
	return nil
}

// CancelExperiment cancels a planned/running experiment: every non-terminal
// phase is finalized as "skipped" (tearing down rules, freezes, and zeus
// attacks) and the experiment becomes 'cancelled'.
func (o *Orchestrator) CancelExperiment(ctx context.Context, experimentID string) error {
	return o.terminateExperiment(ctx, experimentID, "cancelled")
}

// StopExperiment is the operator terminal entry point kept for the /stop
// endpoint: finalize the experiment as completed/failed/cancelled (default
// cancelled), skipping all non-terminal phases.
func (o *Orchestrator) StopExperiment(ctx context.Context, experimentID, finalStatus string) error {
	switch finalStatus {
	case "":
		finalStatus = "cancelled"
	case "completed", "failed", "cancelled":
	default:
		return validationError(fmt.Errorf("orchestrator: invalid final status %q", finalStatus))
	}
	return o.terminateExperiment(ctx, experimentID, finalStatus)
}

// terminateExperiment is the shared cancel/stop path: CAS the experiment to
// the terminal status, then finalize every non-terminal phase as "skipped".
func (o *Orchestrator) terminateExperiment(ctx context.Context, experimentID, finalStatus string) error {
	lk := o.experimentLock(experimentID)
	lk.Lock()
	defer lk.Unlock()

	var (
		terminated bool
		err        error
	)
	if finalStatus == "failed" {
		// The operator's own verdict; the phases below are skipped, not failed.
		terminated, err = o.experiments.FailExperiment(ctx, experimentID, operatorFailReason,
			"planned", "running")
	} else {
		terminated, err = o.experiments.TransitionExperiment(ctx, experimentID, finalStatus,
			"planned", "running")
	}
	if err != nil {
		return err
	}
	if !terminated {
		// Nothing matched the from-set: the row is missing or already terminal.
		exp, err := o.experiments.Get(ctx, experimentID)
		if err != nil {
			return fmt.Errorf("orchestrator: load experiment: %w", err)
		}
		return invalidState("experiment", experimentID, exp.Status, "planned|running",
			fmt.Sprintf("orchestrator: experiment %q is already terminal", experimentID))
	}

	phases, err := o.experiments.ListPhasesForExperiment(ctx, experimentID)
	if err != nil {
		return fmt.Errorf("orchestrator: list phases: %w", err)
	}
	for _, p := range phases {
		switch p.Status {
		case "running", "paused", "draining":
			// finishPhase tears down the poller, rules, freezes, and attacks. A
			// draining phase is skipped straight from draining (no re-drain).
			o.finishPhase(ctx, p.ID, "skipped", "running", "paused", "draining")
		case "pending":
			if _, err := o.experiments.TransitionPhase(ctx, p.ID, "skipped", "pending"); err != nil {
				o.logger.Warn("orchestrator: terminate: skip pending phase failed",
					"phase_id", p.ID, "error", err)
			}
		}
	}
	o.logger.Info("orchestrator: experiment terminated",
		"experiment_id", experimentID, "status", finalStatus)
	return nil
}

// advanceExperiment is the sequential phase scheduler. Phases run one at a
// time in position order; a failed phase skips everything after it (the
// sequential analogue of the old DAG failure cascade); when no phase remains
// startable the experiment is finalized. Idempotent — safe to call
// repeatedly; called from StartExperiment, ResumeExperiment, finishPhase,
// and Recover.
func (o *Orchestrator) advanceExperiment(ctx context.Context, experimentID string) {
	lk := o.experimentLock(experimentID)
	lk.Lock()
	defer lk.Unlock()

	// Only advance a running experiment — cancelled/terminal experiments must
	// not start phases. (Pause is phase-level: a paused phase returns below.)
	exp, err := o.experiments.Get(ctx, experimentID)
	if err != nil {
		o.logger.Warn("orchestrator: advance: get experiment failed",
			"experiment_id", experimentID, "error", err)
		return
	}
	if exp.Status != "running" {
		return
	}

	phases, err := o.experiments.ListPhasesForExperiment(ctx, experimentID)
	if err != nil {
		o.logger.Warn("orchestrator: advance: list phases failed",
			"experiment_id", experimentID, "error", err)
		return
	}

	var failed []*model.ExperimentPhase
	for _, p := range phases {
		switch p.Status {
		case "running", "paused", "draining":
			// A phase in flight (running), paused by the operator, or draining
			// (completing through the drain barrier) blocks the scheduler —
			// sequential execution, the pause gate, and the drain gate.
			return
		case "failed":
			failed = append(failed, p)
		}
	}

	// Failure cascade: later phases assume their predecessors ran, so a
	// failed phase invalidates everything still pending. The experiment's
	// reason names the failed phase(s) and carries their own reasons.
	if len(failed) > 0 {
		for _, p := range phases {
			if p.Status != "pending" {
				continue
			}
			if _, err := o.experiments.TransitionPhase(ctx, p.ID, "skipped", "pending"); err != nil {
				o.logger.Warn("orchestrator: advance: cascade-skip phase failed",
					"phase_id", p.ID, "error", err)
			} else {
				o.logger.Info("orchestrator: phase skipped (earlier phase failed)",
					"phase_id", p.ID)
			}
		}
		o.finalizeExperiment(ctx, experimentID, "failed", cascadeReason(failed))
		return
	}

	// Start the first pending phase.
	for _, p := range phases {
		if p.Status != "pending" {
			continue
		}
		err := o.StartPhase(ctx, p.ID)
		// errAgreementUnchecked is a read that failed before the phase was
		// claimed, so nothing has happened yet and asking again is safe. Ask
		// again here, a few times: nothing else re-walks a running experiment
		// whose next phase is still pending, so giving up at the first blip
		// would leave it waiting until an operator acts or manteion restarts.
		for attempt := 0; errors.Is(err, errAgreementUnchecked) && attempt < len(endWriteBackoff); attempt++ {
			o.logger.Warn("orchestrator: advance: cache-box rule agreement could not be checked; retrying",
				"experiment_id", experimentID, "phase_id", p.ID, "attempt", attempt+1, "error", err)
			select {
			case <-ctx.Done():
			case <-time.After(endWriteBackoff[attempt]):
			}
			if ctx.Err() != nil {
				break
			}
			err = o.StartPhase(ctx, p.ID)
		}
		if err != nil {
			// StartPhase finalizes the phase as failed on enter-sequence
			// errors; the resulting finishPhase re-advances asynchronously
			// and the cascade above collapses the rest.
			if errors.Is(err, errAgreementUnchecked) {
				// Still failing after the retries above. It decides nothing:
				// the phase stays pending until the next advance or a
				// recovery checks again. Not a failure of the phase.
				o.logger.Warn("orchestrator: advance: cache-box rule agreement could not be checked after retries; phase left pending until the experiment is resumed or manteion restarts",
					"experiment_id", experimentID, "phase_id", p.ID, "error", err)
				return
			}
			o.logger.Error("orchestrator: advance: start phase failed",
				"experiment_id", experimentID, "phase_id", p.ID, "error", err)
			if errors.Is(err, ErrValidation) {
				// Refused before its claim (a cache-box rule edited since it
				// was attached), the phase is still pending: fail it with the
				// refusal, or nothing would ever start it and the experiment
				// would wait on it forever.
				o.failPhase(ctx, p.ID, failureReason(err), "pending")
			}
		}
		return
	}

	// Nothing pending, running, or paused — every phase is terminal.
	o.finalizeExperiment(ctx, experimentID, "completed", "")
}

// operatorFailReason is the failure reason of a phase or experiment the
// operator stopped with status=failed (POST .../stop?status=failed).
const operatorFailReason = "stopped by operator as failed"

// cascadeReason words an experiment failed by its phases: each failed phase
// by name with its own reason, in position order.
func cascadeReason(failed []*model.ExperimentPhase) string {
	parts := make([]string, 0, len(failed))
	for _, p := range failed {
		part := fmt.Sprintf("phase %s failed", p.Name)
		if p.FailureReason != "" {
			part += ": " + p.FailureReason
		}
		parts = append(parts, part)
	}
	return strings.Join(parts, "; ")
}

// finalizeExperiment CASes running → terminal so a concurrent cancel/stop
// wins instead of being clobbered, then recomputes the rollup. A "failed"
// finalization records reason (store.FailExperiment) in the same statement.
func (o *Orchestrator) finalizeExperiment(ctx context.Context, experimentID, status, reason string) {
	var (
		ok  bool
		err error
	)
	if status == "failed" {
		ok, err = o.experiments.FailExperiment(ctx, experimentID, reason, "running")
	} else {
		ok, err = o.experiments.TransitionExperiment(ctx, experimentID, status, "running")
	}
	if err != nil {
		o.logger.Warn("orchestrator: finalize experiment failed",
			"experiment_id", experimentID, "status", status, "error", err)
		return
	}
	if !ok {
		return
	}
	if _, err := o.experiments.RecomputeExperimentResults(ctx, experimentID); err != nil {
		o.logger.Warn("orchestrator: finalize: recompute results failed",
			"experiment_id", experimentID, "error", err)
	}
	o.logger.Info("orchestrator: experiment finalized",
		"experiment_id", experimentID, "status", status)
}

// Recover restores in-memory state from the DB after a process restart.
// First, the phases a cancel or stop that failed part-way left under an
// experiment that has ended are ended as it would have: every phase still
// running, paused or draining is ended as 'skipped' through finishPhase, in a
// goroutine (its load stopped, its fault events closed, its services
// bumped), and every pending phase is moved to 'skipped'. Then, for every
// 'running' experiment:
//
//   - 'running' phases get their zeus drivers reconciled (GetAttack with
//     retries; GetRun until zeus answers, until one deadline that every run
//     check of this Recover shares: reconcileBudget from its start). All
//     drivers lost → the phase is failed in a goroutine; survivors → the
//     poller goroutine is respawned; no drivers configured → the phase
//     auto-completes.
//   - 'draining' phases (a recording phase that crashed mid-barrier) re-enter
//     the drain barrier and complete — otherwise they wedge forever and
//     advanceExperiment stalls on them.
//   - 'paused' phases are left alone; they wait for an explicit resume.
//
// A shutdown (ctx ending) during a phase's driver checks leaves that phase
// as it is. Finally the scheduler re-walks each experiment, in a goroutine, to
// cover a crash that landed between phases. Before it returns, Recover starts
// no phase, fails none and waits for no convergence (the only phase it changes
// itself is a pending one of an ended experiment, marked skipped): everything
// that waits for the fleet runs in the background. Recover must be called
// before the API server starts accepting requests.
func (o *Orchestrator) Recover(ctx context.Context) error {
	// One deadline for every zeus check of a workflow run below, so that how
	// long they hold start-up does not grow with the number of runs in flight.
	runCheckDeadline := time.Now().Add(o.reconcileBudget)

	// Nothing is served for a stranded phase any more, but nothing else would
	// ever end it. On a background context like the goroutines below: the zeus
	// stops and the exit bump's wait must not hold up start-up. A failed read
	// leaves them for the next start, as before this sweep existed.
	stranded, err := o.experiments.ListStrandedPhases(ctx)
	if err != nil {
		o.logger.Error("orchestrator: recover: list phases stranded under ended experiments failed",
			"error", err)
	}
	for _, p := range stranded {
		o.logger.Warn("orchestrator: recover: phase still in flight under an ended experiment; skipping it",
			"phase_id", p.ID, "experiment_id", p.ExperimentID, "status", p.Status)
		go o.finishPhase(context.Background(), p.ID, "skipped", "running", "paused", "draining")
	}
	// A pending phase never ran: no load, no fault events, nothing served. It
	// is skipped with the same transition terminateExperiment gives it.
	pending, err := o.experiments.ListPendingPhasesOfEndedExperiments(ctx)
	if err != nil {
		o.logger.Error("orchestrator: recover: list pending phases of ended experiments failed",
			"error", err)
	}
	for _, p := range pending {
		if _, err := o.experiments.TransitionPhase(ctx, p.ID, "skipped", "pending"); err != nil {
			o.logger.Warn("orchestrator: recover: skip pending phase of an ended experiment failed",
				"phase_id", p.ID, "experiment_id", p.ExperimentID, "error", err)
			continue
		}
		o.logger.Info("orchestrator: recover: pending phase of an ended experiment skipped",
			"phase_id", p.ID, "experiment_id", p.ExperimentID)
	}

	exps, _, err := o.experiments.List(ctx,
		store.ExperimentFilter{Status: "running"}, store.Page{Limit: 200})
	if err != nil {
		return fmt.Errorf("recover: list running experiments: %w", err)
	}
	if len(exps) == 0 {
		o.logger.Info("orchestrator: recover: no in-flight experiments")
		return nil
	}

	for _, exp := range exps {
		phases, err := o.experiments.ListPhasesForExperiment(ctx, exp.ID)
		if err != nil {
			o.logger.Error("orchestrator: recover: list phases failed",
				"experiment_id", exp.ID, "error", err)
			continue
		}
		for _, p := range phases {
			switch p.Status {
			case "paused":
				o.logger.Info("orchestrator: recover: paused phase left in place",
					"phase_id", p.ID)
			case "running":
				o.recoverRunningPhase(ctx, p.ID, runCheckDeadline)
			case "draining":
				o.recoverDrainingPhase(p.ID)
			}
		}
		// Heal a crash between phases (nothing in flight, next never started).
		// On a background context like the other recovery goroutines: starting
		// the next phase waits for the fleet to converge on its entry bump, and
		// the fleet cannot poll before the API server listens, so a start made
		// here would only time out and fail a healthy experiment.
		go o.advanceExperiment(context.Background(), exp.ID)
	}
	return nil
}

// recoverRunningPhase reattaches to a phase that was running when the
// process died: reconcile its persisted driver handles against zeus (a run's
// checks end by runCheckDeadline, Recover's shared deadline) and either fail
// it in a goroutine (all lost), respawn its poller (survivors), auto-complete it
// (nothing was configured to start — a rules-only phase), or fail it when load
// was configured but no driver handle was recorded: an entry interrupted by
// the restart, during its convergence wait or before zeus accepted its first
// driver. That phase never started its load, so completing it would run the
// verdict and harvest over no traffic and advance the scheduler; it is failed
// through the normal path instead (nothing to stop; the exit bump makes the
// instances drop the phase's inputs). A failed phase is terminal, so its
// reason asks the operator to create a new phase to retry.
func (o *Orchestrator) recoverRunningPhase(ctx context.Context, phaseID string, runCheckDeadline time.Time) {
	pws, err := o.experiments.ListPhaseWorkflows(ctx, phaseID)
	if err != nil {
		o.logger.Error("orchestrator: recover: list phase workflows failed",
			"phase_id", phaseID, "error", err)
		return
	}

	// Both load-driver kinds must be reconciled: a phase whose only driver is
	// a workflow run (no additive attack) must not be seen as driver-less and
	// wrongly auto-completed while its run is still generating traffic.
	var maxDur time.Duration
	drivers := 0
	for _, pw := range pws {
		if pw.ZeusAttackID != "" {
			drivers++
		}
		if pw.ZeusRunID != "" {
			drivers++
		}
		if d := time.Duration(pw.DurationSec) * time.Second; d > maxDur {
			maxDur = d
		}
	}

	if drivers == 0 && len(pws) > 0 {
		o.logger.Warn("orchestrator: recover: phase has configured load but no driver handle; its entry was interrupted, failing it",
			"phase_id", phaseID, "workflows", len(pws))
		// On a background context like the auto-complete below: the exit bump's
		// wait needs the fleet to poll, and Recover returns before the API
		// server accepts requests.
		go o.failPhase(context.Background(), phaseID, recoverInterruptedEntryReason, "running")
		return
	}
	if drivers == 0 {
		if o.autoComplete {
			o.logger.Info("orchestrator: recover: phase has no load drivers; auto-completing",
				"phase_id", phaseID)
			go o.finishPhase(context.Background(), phaseID, "completed", "running")
		}
		return
	}

	if o.zeusClient != nil {
		var lost []string // one line per driver zeus no longer knows
		for _, pw := range pws {
			if pw.ZeusAttackID != "" {
				if err := o.reconcileOneAttack(ctx, phaseID, pw.ZeusAttackID); err != nil {
					lost = append(lost, fmt.Sprintf("attack %s for workflow %s: %v", pw.ZeusAttackID, pw.WorkflowID, err))
				}
			}
			if pw.ZeusRunID != "" {
				if err := o.reconcileOneRun(ctx, phaseID, pw.ZeusRunID, runCheckDeadline); err != nil {
					lost = append(lost, fmt.Sprintf("run %s for workflow %s: %v", pw.ZeusRunID, pw.WorkflowID, err))
				}
			}
		}
		if ctx.Err() != nil {
			// A shutdown during the checks: a call it cut short says nothing
			// about the driver, so nothing is failed, and no poller is started
			// for a process that is stopping. The next start checks again.
			o.logger.Info("orchestrator: recover: interrupted while checking the phase's zeus drivers; left as it is",
				"phase_id", phaseID)
			return
		}
		if len(lost) == drivers {
			o.logger.Warn("orchestrator: recover: all zeus load drivers lost; marking phase failed",
				"phase_id", phaseID)
			// On a background context like the interrupted entry above: the exit
			// bump's wait needs the fleet to poll, which it cannot before the API
			// server listens. Recover's scheduler re-walk returns while the phase
			// is still running; the fail's own re-walk then cascades.
			go o.failPhase(context.Background(), phaseID, fmt.Sprintf("recovery: all %d zeus load drivers lost after restart: %s",
				drivers, strings.Join(lost, "; ")), "running")
			return
		}
		if len(lost) > 0 {
			o.logger.Warn("orchestrator: recover: some zeus load drivers lost; continuing with survivors",
				"phase_id", phaseID, "lost", len(lost), "total", drivers)
		}
	}

	o.spawnPoller(phaseID, maxDur)
	o.logger.Info("orchestrator: recover: running phase restored",
		"phase_id", phaseID, "drivers", drivers)
}

// recoverDrainingPhase re-drives a phase that was mid-drain when the process
// died. finishPhase's from-set includes 'draining', so completing "from
// draining" self-CASes back into the drain barrier and runs it to terminal.
// Spawned on a background context (mirroring recoverRunningPhase's auto-complete
// goroutine): the barrier can block up to the drain timeout, and Recover must
// return before the API server starts accepting requests.
func (o *Orchestrator) recoverDrainingPhase(phaseID string) {
	o.logger.Info("orchestrator: recover: re-entering drain barrier for draining phase",
		"phase_id", phaseID)
	go o.finishPhase(context.Background(), phaseID, "completed", "draining")
}

// recoverInterruptedEntryReason is the failure reason of a running phase that
// recovery finds with configured load but no driver handle recorded.
const recoverInterruptedEntryReason = "entry interrupted by a manteion restart; create a new phase to retry"

// The run reconcile's bounds (reconcileOneRun): the default budget for all of
// Recover's run checks, the bound on each call, and the backoff between a
// run's calls (the last step repeats).
const (
	defaultReconcileBudget = 20 * time.Second
	reconcileCallTimeout   = 5 * time.Second
)

var reconcileRunBackoff = [...]time.Duration{1 * time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second}

const reconcileRetries = 3

var reconcileBackoff = [reconcileRetries]time.Duration{
	100 * time.Millisecond, 500 * time.Millisecond, 2 * time.Second,
}

// reconcileOneAttack calls Zeus.GetAttack with retries to tolerate transient
// errors. Returns nil when zeus still knows the attack, else the last error
// (the failure reason's per-driver text).
func (o *Orchestrator) reconcileOneAttack(ctx context.Context, phaseID, attackID string) error {
	var lastErr error
	for attempt := 0; attempt < reconcileRetries; attempt++ {
		_, err := o.zeusClient.GetAttack(ctx, attackID)
		if err == nil {
			return nil
		}
		lastErr = err
		if attempt < reconcileRetries-1 {
			time.Sleep(reconcileBackoff[attempt])
		}
	}
	o.logger.Warn("orchestrator: recover: zeus attack not found after retries",
		"phase_id", phaseID, "attack_id", attackID, "error", lastErr)
	return lastErr
}

// reconcileOneRun asks zeus whether it still knows a workflow run (the k6
// subprocess survives a manteion restart because it runs inside zeus; it is
// lost only if zeus itself restarted). Only zeus answering that it does not
// know the run (404, zeus.ErrRunNotFound) returns an error, the driver's
// "lost" line. Any other failure says nothing about the run (connection
// refused while zeus is itself restarting, a timeout, a 5xx): it is retried,
// each call bounded by reconcileCallTimeout and by deadline (Recover's, shared
// by every run it checks) and the calls spaced by reconcileRunBackoff, until
// the next wait would reach deadline or ctx ends. A run reached after deadline
// gets no call. In every such case the run is handed to the phase's poller
// (nil), which carries on while zeus knows the run and fails the phase on
// zeus's 404 once it answers.
func (o *Orchestrator) reconcileOneRun(ctx context.Context, phaseID, runID string, deadline time.Time) error {
	var lastErr error
	attempts := 0
	for ctx.Err() == nil && time.Until(deadline) > 0 {
		attempts++
		callCtx, cancel := context.WithTimeout(ctx, min(reconcileCallTimeout, time.Until(deadline)))
		_, err := o.zeusClient.GetRun(callCtx, runID)
		cancel()
		if err == nil {
			return nil
		}
		if errors.Is(err, zeus.ErrRunNotFound) {
			o.logger.Warn("orchestrator: recover: zeus no longer knows run",
				"phase_id", phaseID, "run_id", runID, "error", err)
			return err
		}
		lastErr = err
		wait := reconcileRunBackoff[min(attempts, len(reconcileRunBackoff))-1]
		if wait >= time.Until(deadline) || !sleepCtx(ctx, wait) {
			break
		}
	}
	switch {
	case ctx.Err() != nil:
		// A shutdown, not zeus: the process is about to stop.
		o.logger.Info("orchestrator: recover: interrupted while asking zeus about run; the poller takes it over",
			"phase_id", phaseID, "run_id", runID, "attempts", attempts)
	case attempts == 0:
		o.logger.Warn("orchestrator: recover: zeus checks reached recovery's deadline; the poller takes run over unchecked",
			"phase_id", phaseID, "run_id", runID, "budget", o.reconcileBudget)
	default:
		o.logger.Warn("orchestrator: recover: zeus did not answer for run by recovery's deadline; the poller takes it over",
			"phase_id", phaseID, "run_id", runID, "attempts", attempts, "budget", o.reconcileBudget, "error", lastErr)
	}
	return nil
}

// sleepCtx waits d, or less when ctx ends first; it reports whether the whole
// wait elapsed.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
