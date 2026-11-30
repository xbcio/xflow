package xflow

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"sync"
	"time"

	"github.com/xbcio/xflow/backend"
	"github.com/xbcio/xflow/engine"
	"github.com/xbcio/xflow/execution"
	"github.com/xbcio/xflow/namespace"
	"github.com/xbcio/xflow/observability/tracing"
	"github.com/xbcio/xflow/store"
	"github.com/xbcio/xflow/types"
)

// bindDeprecationOnce ensures the legacy Provider.Bind fallback warning is
// logged only once per process, not on every Engine construction.
var bindDeprecationOnce sync.Once

// Engine is the user-facing workflow engine.
//
// Engine itself is mode-agnostic: NewLocal and NewCluster both assemble it
// from a backend.Provider via newFromConfig, and every field below is used by
// both modes. Mode-specific setup lives in local.go / cluster.go.
type Engine struct {
	eng              *engine.Engine
	registry         engine.HandlerRegistry
	workflowRegistry backend.WorkflowRegistry
	triggerRuntime   *triggerRuntime
	waiter           backend.Waiter
	stopFns          []func()
	// nonOwning marks a facade over resources owned by Server. Its Stop method
	// is deliberately a no-op so callers cannot stop the Server's dispatcher,
	// consumers, registries, or other lifecycle-owned resources.
	nonOwning           bool
	allowDirectHandlers bool
	executionMode       ExecutionMode
	logger              engine.Logger
	// paramValidation is the WithParamValidation mode AddWorkflow applies.
	paramValidation types.ParamValidationMode
	// stopOnce guarantees the stopFns run at most once. The local queue's
	// shutdown closes a channel that panics on a second close, so Stop must be
	// idempotent for callers that defer Stop and also stop explicitly.
	stopOnce sync.Once
	// mu serializes workflow registration and protects the handler mirrors plus
	// per-workflow FAF handler bindings from concurrent mutation.
	mu sync.Mutex
	// directHandlerNames tracks LocalNode handler names this Engine has already
	// registered, keyed by node name with the registering workflow's name as the
	// value. LocalNode handlers are registered into a process-global map (see
	// execution.Registry.RegisterNodeHandler), so a second workflow reusing the
	// same node name silently shadows the first. This map surfaces that
	// collision as a warning instead of failing silently.
	directHandlerNames map[string]string
	// directHandlers and globalHandlers mirror the node-name and node-type
	// handlers this Engine registered into the process registry. The
	// HandlerRegistrar write API exposes neither reads nor unregistration, so
	// these mirrors let AddWorkflow restore a previously-overwritten handler
	// when a later step of the same call fails (rollback). Guarded by e.mu.
	directHandlers map[string]types.ActionHandler
	globalHandlers map[string]types.ActionHandler
	// fafHandlers pins a locally registered FAF workflow ID to its exact action
	// handler. It must not resolve through directHandlers at dispatch time:
	// direct handler names are process-global and can be shadowed by a later
	// workflow registration.
	fafHandlers map[types.WorkflowID]fafHandlerBinding

	// artifactStore for ScriptFile resolution (AddWorkflow) and embedded-runner
	// artifact_digest resolution (Execute). nil = disabled.
	artifactStore *store.ArtifactStore
	// scheduleOverrides holds the trigger-node overlays the in-process trigger
	// host merges into a node's activation parameters. nil = no overlays.
	scheduleOverrides store.ScheduleOverrideStore
	// resourcePool is the process-owned pool supplied to embedded execution.
	// FAF reuses it so resource-aware actions retain local execution parity
	// without introducing any execution persistence.
	resourcePool types.ResourcePool
	// tracer is the local-execution tracer (WithTracer). Nil means no
	// xflow.local.task spans for embedded tasks or FAF.
	tracer tracing.Tracer
}

// validateNamespaceConfig rejects a namespace that the key schema cannot
// safely embed. It runs in the constructors, before any provider (and, for
// NewCluster, its Redis client) is constructed, so a misconfigured namespace
// fails without leaving resources nothing would close behind. The value ends
// up in Redis keys, queue names and directory prefixes: one carrying the
// schema's own delimiters would mint colliding keys silently, long after the
// misconfiguration is out of sight.
func validateNamespaceConfig(cfg *engineConfig) error {
	if cfg.namespace == "" {
		return nil
	}
	if err := namespace.Validate(cfg.namespace); err != nil {
		return fmt.Errorf("invalid namespace: %w", err)
	}
	return nil
}

// newFromConfig assembles an Engine from a resolved engineConfig and a backend provider.
func newFromConfig(cfg *engineConfig, provider backend.Provider) (*Engine, error) {
	if cfg.state == nil {
		cfg.state = provider.State()
	}
	if cfg.queue == nil {
		cfg.queue = provider.Queue()
	}
	if cfg.registry == nil {
		cfg.registry = provider.Registry()
	}
	if cfg.waiter == nil {
		if w, ok := provider.(backend.Waiter); ok {
			cfg.waiter = w
		}
	}

	var engOpts []engine.Option
	if cfg.hooks != nil {
		engOpts = append(engOpts, engine.WithHooks(cfg.hooks))
	}
	if cfg.logger != nil {
		engOpts = append(engOpts, engine.WithLogger(cfg.logger))
	}
	// Single-namespace embedded deployments: stamp the configured tenant onto
	// every lease so it survives the local queue's context.Background()
	// worker (see sdk WithNamespace). Unset in multi-namespace deployments,
	// where the control plane names each lease per claim. The value was
	// validated by the constructor (validateNamespaceConfig) before any
	// provider was built.
	if cfg.namespace != "" {
		engOpts = append(engOpts, engine.WithNamespace(cfg.namespace))
	}
	if cfg.executionMode == ExecutionModeTransient {
		engOpts = append(engOpts, engine.WithSuspendDisabled(ErrTransientSuspendUnsupported))
	}
	// A map node's batches run in this process, so this engine needs the
	// executor that runs their body. A body always forbids suspend: it runs once
	// per item with no external identity to resume against, so a suspended item
	// would park a sub-execution nothing can ever signal.
	//
	// The artifact resolver is threaded in explicitly: a body member is executed
	// by a fresh backend the body executor builds, not by the engine's own, so
	// the resolver NewLocal/NewCluster installed does not reach a ScriptFile
	// node nested inside a map body.
	if bodies := newBatchBodyExecutor(cfg.registry, true, artifactCodeResolverFor(cfg.artifactStore), artifactStreamResolverFor(cfg.artifactStore), cfg.subgraphHooks); bodies != nil {
		engOpts = append(engOpts, engine.WithBatchBodyExecutor(bodies))
	}

	// The sub-workflow resolver is the dispatch-time half of an
	// xflow.subworkflow node: the engine re-resolves each node's pinned
	// reference against this registry before it starts a child. An engine with
	// no registry resolves nothing, and such a node is then refused at
	// submission rather than run against whatever registered later.
	workflowRegistry := provider.WorkflowRegistry()
	if workflowRegistry != nil {
		engOpts = append(engOpts, engine.WithSubWorkflowResolver(newSubWorkflowResolver(workflowRegistry)))
	}

	eng := engine.New(cfg.state, cfg.queue, engOpts...)

	if vc, ok := cfg.registry.(execution.VersionConfigurator); ok {
		if cfg.versionPolicySet {
			vc.SetVersionPolicy(cfg.versionPolicy)
		}
		if cfg.logger != nil {
			vc.SetLogger(cfg.logger)
		}
	}

	e := &Engine{
		eng:                 eng,
		registry:            cfg.registry,
		workflowRegistry:    workflowRegistry,
		waiter:              cfg.waiter,
		stopFns:             cfg.stopFns,
		allowDirectHandlers: cfg.allowDirectHandlers,
		executionMode:       cfg.executionMode,
		logger:              cfg.logger,
		paramValidation:     cfg.paramValidation.OrDefault(),
		directHandlerNames:  make(map[string]string),
		directHandlers:      make(map[string]types.ActionHandler),
		globalHandlers:      make(map[string]types.ActionHandler),
		fafHandlers:         make(map[types.WorkflowID]fafHandlerBinding),
		artifactStore:       cfg.artifactStore,
		scheduleOverrides:   cfg.scheduleOverrides,
		resourcePool:        cfg.resourcePool,
		tracer:              cfg.tracer,
	}
	e.triggerRuntime = newTriggerRuntime(e, provider.TriggerPrimitives())

	if err := e.registerNodeDefinitions(cfg.nodes); err != nil {
		return nil, err
	}

	if sb, ok := provider.(backend.StartBinder); ok {
		stop, err := sb.StartBinding(eng)
		if err != nil {
			return nil, fmt.Errorf("xflow: start backend: %w", err)
		}
		e.stopFns = append(e.stopFns, stop)
	} else {
		// Deprecated compatibility path: legacy providers only expose the
		// error-swallowing Bind contract. We keep it so external backend
		// implementations continue to compile, but production backends should
		// implement backend.StartBinder.
		bindDeprecationOnce.Do(func() {
			log.Println("xflow: warning: backend.Provider does not implement backend.StartBinder; using deprecated Bind path that cannot propagate consumer start errors")
		})
		stop := provider.Bind(eng)
		e.stopFns = append(e.stopFns, stop)
	}
	e.stopFns = append(e.stopFns, func() { _ = e.triggerRuntime.Close(context.Background()) })

	return e, nil
}

// newNonOwningEngineFacade exposes an already-assembled control-plane core to
// trusted in-process callers without binding, starting, or owning anything.
// The Server remains responsible for all provider and dispatcher lifecycle.
func newNonOwningEngineFacade(core *engine.Engine, provider backend.Provider) *Engine {
	e := &Engine{
		eng:                core,
		registry:           provider.Registry(),
		workflowRegistry:   provider.WorkflowRegistry(),
		nonOwning:          true,
		directHandlerNames: make(map[string]string),
		directHandlers:     make(map[string]types.ActionHandler),
		globalHandlers:     make(map[string]types.ActionHandler),
		fafHandlers:        make(map[types.WorkflowID]fafHandlerBinding),
	}
	if waiter, ok := provider.(backend.Waiter); ok {
		e.waiter = waiter
	}
	return e
}

// Stop shuts down background services and releases resources.
// Stop functions are called in LIFO order. Stop is idempotent: repeated calls
// after the first are no-ops (the local queue panics on a double close, so the
// stopFns must run exactly once). For a non-owning Server facade, Stop is a
// no-op because Server owns the underlying lifecycle.
func (e *Engine) Stop() {
	if e == nil || e.nonOwning {
		return
	}
	e.stopOnce.Do(func() {
		for i := len(e.stopFns) - 1; i >= 0; i-- {
			e.stopFns[i]()
		}
	})
}

// ReloadSchedule re-reads one trigger node's schedule overlay and applies it to
// the subscription this process hosts. It is what control.ScheduleManager calls
// after an operator retimes or pauses a schedule, and it is why the manager does
// not have to know whether the host is in this process.
//
// An engine that hosts nothing (a non-owning Server facade, or one built
// without a trigger runtime) reports success: there is no subscription here to
// re-point, and the workflow is hosted by whatever process owns its entry
// activations.
func (e *Engine) ReloadSchedule(ctx context.Context, ns namespace.Namespace, workflowID types.WorkflowID, node string) error {
	if e == nil || e.triggerRuntime == nil {
		return nil
	}
	return e.triggerRuntime.ReloadSchedule(ctx, ns, workflowID, node)
}

// EmitScheduleInstant fires one instant of a workflow's schedule, as a backfill
// asks for. It is the local trigger host's half of the schedule API's backfill:
// the manager plans the instants and this process — the one hosting the trigger
// — builds and admits the firing of each.
//
// An engine that hosts nothing reports that it cannot: unlike ReloadSchedule,
// where "not hosted here" and "done" are the same non-event, a backfill asked of
// a process that hosts no trigger is a request this deployment cannot serve, and
// the API answers it as such rather than as a success that fired nothing.
func (e *Engine) EmitScheduleInstant(ctx context.Context, ns namespace.Namespace, workflowID types.WorkflowID, node string, instant time.Time) (types.ExecutionID, bool, error) {
	if e == nil || e.triggerRuntime == nil {
		return "", false, errors.New("xflow: this engine hosts no triggers")
	}
	return e.triggerRuntime.emitScheduleInstant(ctx, ns, workflowID, node, instant)
}

// WebhookHandler returns the http.Handler that serves the routes this engine's
// xflow.trigger.webhook nodes registered, or nil when the engine owns no
// trigger runtime (a non-owning Server facade does not).
//
// A host embedding the engine must mount the result on its own listener.
// Nothing else mounts it: the control-plane API has no webhook route, and a
// remote-hosted runner's trigger runtime fails closed on webhooks, so without
// this call a webhook workflow activates successfully and then never receives a
// request — the trigger's route exists but is unreachable.
func (e *Engine) WebhookHandler() http.Handler {
	if e == nil || e.triggerRuntime == nil || e.triggerRuntime.webhooks == nil {
		return nil
	}
	return e.triggerRuntime.webhooks
}

func cfgAllowsDirectHandlers(e *Engine) bool {
	if e == nil {
		return false
	}
	return e.allowDirectHandlers
}
