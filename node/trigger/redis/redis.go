// Package redis implements the xflow.trigger.redis trigger: it consumes
// a Redis Stream consumer group or a Pub/Sub channel and emits one TriggerEvent
// per message.
package redis

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	nodeinternal "github.com/xbcio/xflow/node/internal"
	"github.com/xbcio/xflow/node/registry"

	"github.com/spf13/cast"
	"github.com/xbcio/xflow/node/internal/utils/conv"
	"github.com/xbcio/xflow/node/trigger/internal/emitonce"
	"github.com/xbcio/xflow/node/trigger/internal/seedadmit"

	"github.com/xbcio/xflow/types"
)

// defaultTriggerMaxInflight bounds the concurrent emit goroutines this trigger
// runs. The kafka trigger declares its own constant of the same value; the two
// are independent per-trigger backpressure windows that happen to coincide, NOT
// a contract that must stay in sync. Change one without changing the other.
const defaultTriggerMaxInflight = 64

// Consumer delivers Redis Stream / Pub/Sub messages. The host process supplies
// the implementation; see newConsumer.
type Consumer interface {
	Messages() <-chan Message
	Close() error
}

// redisSubscription is the subscription handle Activate returns: the Close
// surface every trigger provides, plus the optional health surface declared by
// types.SubscriptionHealth. done closes when the reader loop exits for any
// reason (Close, parent cancellation, consumer stream end, or the renewable
// lock being lost), which lets the runner's activation tracker stop reporting
// an activation whose subscription died on its own.
type redisSubscription struct {
	closeFn types.CloseFunc
	done    <-chan struct{}
}

func (s *redisSubscription) Close(ctx context.Context) error { return s.closeFn(ctx) }

func (s *redisSubscription) Done() <-chan struct{} { return s.done }

var _ types.SubscriptionHealth = (*redisSubscription)(nil)

// Message is one Redis Stream entry or Pub/Sub delivery.
type Message struct {
	ID      string
	Stream  string
	Channel string
	Payload []byte
	Values  map[string]any
	Time    time.Time
}

// ConsumerConfig is the resolved subscription shape handed to newConsumer.
//
// Username and Password are filled from the node's supplies, never from Params.
// That is the same arrangement the kafka trigger uses for SASL credentials, and
// it keeps a credential out of the stored, hashed definition entirely, which
// ParamSpec.Secret (an editor masking hint) cannot do.
type ConsumerConfig struct {
	Addr        string
	DB          int
	Username    string
	Password    string
	DialTimeout time.Duration

	Mode     string
	Stream   string
	Group    string
	Consumer string
	StartID  string
	Channel  string

	PayloadField string
	ClaimMinIdle time.Duration
	MaxInflight  int
}

// newConsumer is the consumer factory seam. It stays UNEXPORTED on purpose:
// tests in this package swap it, but the production builder offers no injection
// point (see the spec's decision 3 — test reachability must not shape the API).
var newConsumer = newRedisConsumer

var pubSubLockTTL = time.Minute

// Tuning holds the knobs that only stream mode has, kept out of the top-level
// param surface the way the kafka trigger keeps its own: an operator
// configuring a stream needs addr/stream/group and nothing else, and burying
// the rest here means adding one later does not widen what everybody sees.
type Tuning struct {
	DB           int
	Consumer     string
	StartID      string
	PayloadField string
	ClaimMinIdle time.Duration
	DialTimeout  time.Duration
}

func (t Tuning) isZero() bool { return t == Tuning{} }

func (t Tuning) rawParams() map[string]any {
	params := map[string]any{}
	if t.DB != 0 {
		params["db"] = t.DB
	}
	if t.Consumer != "" {
		params["consumer"] = t.Consumer
	}
	if t.StartID != "" {
		params["start_id"] = t.StartID
	}
	if t.PayloadField != "" {
		params["payload_field"] = t.PayloadField
	}
	if t.ClaimMinIdle > 0 {
		params["claim_min_idle"] = t.ClaimMinIdle.String()
	}
	if t.DialTimeout > 0 {
		params["dial_timeout"] = t.DialTimeout.String()
	}
	return params
}

// Node is the xflow.trigger.redis trigger node.
type Node struct {
	nodeinternal.BaseTrigger
	AddrValue        string
	ModeValue        string
	StreamValue      string
	GroupValue       string
	ChannelValue     string
	MaxInflightValue int
	TuningValue      Tuning
}

// New returns a redis trigger defaulting to stream mode.
func New() *Node {
	return &Node{ModeValue: "stream", MaxInflightValue: defaultTriggerMaxInflight}
}

// Addr sets the Redis server address ("host:port"). Credentials do not belong
// here: attach a supply to the node instead, and see mergedSupplyContent.
func (n *Node) Addr(addr string) *Node {
	n.AddrValue = addr
	return n
}

func (n *Node) Mode(mode string) *Node {
	n.ModeValue = mode
	return n
}

func (n *Node) Stream(stream string) *Node {
	n.StreamValue = stream
	return n
}

func (n *Node) Group(group string) *Node {
	n.GroupValue = group
	return n
}

func (n *Node) Channel(channel string) *Node {
	n.ChannelValue = channel
	return n
}

func (n *Node) MaxInflight(max int) *Node {
	n.MaxInflightValue = max
	return n
}

func (n *Node) Tuning(tuning Tuning) *Node {
	n.TuningValue = tuning
	return n
}

func init() { registry.RegisterTrigger(&Node{}) }

func (n *Node) Descriptor() types.Descriptor {
	return types.Descriptor{
		Type:        "xflow.trigger.redis",
		Kind:        types.NodeKindTrigger,
		DisplayName: "Redis Trigger",
		Description: "消费 Redis Stream 或订阅 Pub/Sub 频道并触发工作流。",
		Category:    "trigger",
		Examples: []types.DescriptorExample{{
			Name: "消费订单流",
			Params: map[string]any{
				"addr":   "127.0.0.1:6379",
				"mode":   "stream",
				"stream": "orders",
				"group":  "xflow-orders",
			},
		}},
		CardSummary: []string{"addr", "stream+channel"},
		Params: []types.ParamSpec{
			{Name: "addr", DisplayName: "Address", Type: types.ParamString, Required: true, Description: "Redis server address, host:port. Credentials are not params: attach a supply with username/password to the node.",
				Group: "connection", Constraints: nodeinternal.Format(nodeinternal.FormatHostPort)},
			// Not Required: configFromParams treats an unset mode as stream,
			// and the SDK writes the Default when the param is absent. The
			// nil in the conditions below is that same fallback.
			{Name: "mode", DisplayName: "Mode", Type: types.ParamString, Required: false, Default: "stream",
				Group: "connection",
				Enum: []types.EnumOption{
					{Value: "stream", DisplayName: "Stream", Description: "Consume a Redis Stream through a consumer group"},
					{Value: "pubsub", DisplayName: "Pub/Sub", Description: "Subscribe to a Pub/Sub channel (one active replica)"},
				}},
			{Name: "stream", DisplayName: "Stream", Type: types.ParamString,
				Group:        "connection",
				VisibleWhen:  nodeinternal.CondIn("mode", "stream", nil),
				RequiredWhen: nodeinternal.CondIn("mode", "stream", nil)},
			{Name: "group", DisplayName: "Group", Type: types.ParamString,
				Group:        "connection",
				VisibleWhen:  nodeinternal.CondIn("mode", "stream", nil),
				RequiredWhen: nodeinternal.CondIn("mode", "stream", nil)},
			{Name: "channel", DisplayName: "Channel", Type: types.ParamString,
				Group:        "connection",
				VisibleWhen:  nodeinternal.CondEq("mode", "pubsub"),
				RequiredWhen: nodeinternal.CondEq("mode", "pubsub")},
			{Name: "max_inflight", DisplayName: "Max Inflight", Type: types.ParamNumber, Default: float64(defaultTriggerMaxInflight), Group: "advanced"},
			{Name: "tuning", DisplayName: "Tuning", Type: types.ParamObject, Description: "Stream-mode knobs: db (0), consumer (defaults to the node name), start_id (\"$\", i.e. only entries added after the group is created), payload_field (unset means the whole entry is JSON-encoded into the event payload), claim_min_idle (\"1m\"), dial_timeout (\"10s\"). Durations are strings. claim_min_idle is how long an unacknowledged entry must sit before another consumer takes it over, so it must exceed the slowest workflow this stream drives or entries will be delivered twice.",
				// Not hidden in pubsub mode: db and dial_timeout configure the
				// client both modes share (newRedisConsumer). The other four
				// are read only by the stream loop.
				Group: "advanced",
				Fields: []types.ParamSpec{
					{Name: "db", DisplayName: "DB", Type: types.ParamNumber, Description: "Database index; default 0"},
					{Name: "consumer", DisplayName: "Consumer", Type: types.ParamString, Description: "Consumer name inside the group (stream mode); defaults to the node name"},
					{Name: "start_id", DisplayName: "Start ID", Type: types.ParamString, Description: "Group start ID (stream mode); default \"$\""},
					{Name: "payload_field", DisplayName: "Payload Field", Type: types.ParamString, Description: "Entry field used as the payload (stream mode); unset JSON-encodes the whole entry"},
					{Name: "claim_min_idle", DisplayName: "Claim Min Idle", Type: types.ParamString, Description: "Positive duration (stream mode); default 1m",
						Widget: nodeinternal.WidgetDuration, Constraints: nodeinternal.Format(nodeinternal.FormatDuration)},
					{Name: "dial_timeout", DisplayName: "Dial Timeout", Type: types.ParamString, Description: "Positive duration; default 10s",
						Widget: nodeinternal.WidgetDuration, Constraints: nodeinternal.Format(nodeinternal.FormatDuration)},
				}},
		},
		Groups: []types.GroupSpec{
			{Key: "connection", DisplayName: "Connection"},
			{Key: "advanced", DisplayName: "Advanced", Collapsed: true},
		},
		Outputs: []types.PortSpec{{Name: "main", DisplayName: "Main"}},
		Docs: "Consumes a Redis stream (consumer group) or pub/sub channel. Each delivery " +
			"seeds the workflow with `mode` (\"stream\" or \"pubsub\"), `stream`, `channel`, " +
			"`values` (the entry fields as a map), and `payload` (the entry payload as a " +
			"string).",
		OutputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"mode":    map[string]any{"type": "string", "enum": []any{"stream", "pubsub"}},
				"stream":  map[string]any{"type": "string"},
				"channel": map[string]any{"type": "string"},
				"values":  map[string]any{"type": "object", "additionalProperties": true},
				"payload": map[string]any{"type": "string"},
			},
		},
	}
}

func (n *Node) NodeType() string { return "xflow.trigger.redis" }
func (n *Node) RawParams() any {
	mode := n.ModeValue
	if mode == "" {
		mode = "stream"
	}
	maxInflight := n.MaxInflightValue
	if maxInflight <= 0 {
		maxInflight = defaultTriggerMaxInflight
	}
	params := map[string]any{
		"addr":         n.AddrValue,
		"mode":         mode,
		"stream":       n.StreamValue,
		"group":        n.GroupValue,
		"channel":      n.ChannelValue,
		"max_inflight": maxInflight,
	}
	// Omitted entirely when unset, matching the kafka trigger: a key that is
	// always written would move the definition hash of every workflow that
	// never asked for it.
	if !n.TuningValue.isZero() {
		params["tuning"] = n.TuningValue.rawParams()
	}
	return params
}
func (n *Node) OnError(s types.OnError) types.Builder {
	n.SetOnError(s)
	return n
}
func (n *Node) TriggerHandler() types.TriggerHandler { return n }

func (n *Node) Activate(ctx context.Context, in *types.TriggerActivateInput) (types.TriggerSubscription, error) {
	cfg, err := configFromParams(in.Params, mergedSupplyContent(in.Supplies))
	if err != nil {
		return nil, err
	}
	if cfg.Consumer == "" {
		// The consumer name is this runner's identity inside the group, and it
		// decides which pending entries are its own. Defaulting to the node
		// name keeps it stable across restarts, so a runner that comes back
		// reclaims what it left behind instead of orphaning it under a name
		// nothing will ever use again.
		cfg.Consumer = in.NodeName
	}
	var (
		lock      types.TriggerLock
		renewable types.RenewableTriggerLock
	)
	// The pub/sub lock exists to keep ONE replica subscribed: a Pub/Sub channel
	// has no consumer group, so every subscriber receives every message and N
	// replicas would run N executions per publish. On the entry-seed path the
	// lock is not taken at all — the control plane's admission-key
	// deduplication is the single authority on how many executions a message
	// produces, and a second, runner-side lock would be a second source of
	// truth for the same question (spec 2026-10-12 §4). The replica count is
	// held to one at compile time instead (engine/graph), because the fallback
	// identity for pub/sub is a hash of channel and payload: it merges what two
	// subscribers cannot tell apart, not what an operator actually wants
	// duplicated.
	if cfg.Mode == "pubsub" && !seedadmit.Enabled(in) {
		l, ok, err := in.Runtime.TryLock(ctx, "trigger:"+string(in.WorkflowID)+":"+in.NodeName+":pubsub", pubSubLockTTL)
		if err != nil || !ok {
			return nil, err
		}
		r, ok := l.(types.RenewableTriggerLock)
		if !ok {
			_ = l.Release(ctx)
			return nil, errors.New("redis pubsub trigger requires renewable lock")
		}
		lock = l
		renewable = r
	}
	consumer, err := newConsumer(cfg)
	if err != nil {
		if lock != nil {
			_ = lock.Release(ctx)
		}
		return nil, err
	}
	runCtx, cancel := context.WithCancel(ctx)
	sem := make(chan struct{}, cfg.MaxInflight)
	done := make(chan struct{})
	var (
		emitWG    sync.WaitGroup
		closeOnce sync.Once
		closeErr  error
	)
	stop := func(releaseCtx context.Context) error {
		closeOnce.Do(func() {
			cancel()
			if err := consumer.Close(); err != nil {
				closeErr = err
			}
			if lock != nil {
				if err := lock.Release(releaseCtx); err != nil && closeErr == nil {
					closeErr = err
				}
			}
		})
		return closeErr
	}
	go func() {
		defer close(done)
		for {
			select {
			case <-runCtx.Done():
				return
			case msg, ok := <-consumer.Messages():
				if !ok {
					return
				}
				select {
				case sem <- struct{}{}:
				case <-runCtx.Done():
					return
				}
				emitWG.Add(1)
				go func(msg Message) {
					defer emitWG.Done()
					defer func() { <-sem }()
					// Acknowledge only what actually reached the engine. An
					// unacknowledged entry stays pending and is reclaimed
					// later, so a crash between emit and ack costs a duplicate
					// rather than a lost message. Acknowledging unconditionally
					// would turn every emit failure into silent data loss.
					if emitMessage(runCtx, in, cfg.Mode, msg) {
						ackMessage(runCtx, consumer, msg)
					}
				}(msg)
			}
		}
	}()
	if renewable != nil {
		renewEvery := pubSubLockTTL / 2
		if renewEvery <= 0 {
			renewEvery = time.Millisecond
		}
		ticker := time.NewTicker(renewEvery)
		go func() {
			defer ticker.Stop()
			for {
				select {
				case <-runCtx.Done():
					return
				case <-ticker.C:
					renewed, err := renewable.Renew(runCtx, pubSubLockTTL)
					if err != nil || !renewed {
						_ = stop(context.Background())
						return
					}
				}
			}
		}()
	}
	return &redisSubscription{
		closeFn: types.CloseFunc(func(context.Context) error {
			err := stop(context.Background())
			// Wait for in-flight emit goroutines to finish so shutdown does not
			// drop events still being processed. done is closed by the main loop
			// once it returns from runCtx.Done() (cancelled by stop above), but
			// emitWG.Wait() is the real barrier for the worker goroutines.
			emitWG.Wait()
			<-done
			return err
		}),
		done: done,
	}, nil
}

// admitRetry is the retry policy one message's admission uses. It is a variable
// so a test can shrink the window: the production cadence is 200ms per retry,
// which no test should have to wait out.
var admitRetry = seedadmit.DefaultRetry

// emitMessage reports whether the message is finished with, which is what the
// caller acknowledges on. A duplicate counts as finished — some earlier
// delivery already reached the engine — while a dedup lookup or an emit that
// errored does not, because the trigger cannot tell whether it emitted or not
// and leaving the entry pending costs a redelivery rather than a lost message.
// A failed emit releases the dedup claim, so that redelivery is not mistaken
// for a duplicate and dropped.
func emitMessage(ctx context.Context, in *types.TriggerActivateInput, mode string, msg Message) bool {
	event := newRedisTriggerEvent(in.NodeName, mode, msg)
	if seedadmit.Enabled(in) {
		return admitRedisMessage(ctx, in, mode, msg, event)
	}
	_, err := emitonce.Emit(ctx, in, "trigger:"+string(in.WorkflowID)+":"+in.NodeName+":"+event.ID, 24*time.Hour, event)
	return err == nil
}

// newRedisTriggerEvent builds the event for one delivered message. It is shared
// by the two paths so the payload a downstream node sees cannot depend on which
// one admitted the message.
func newRedisTriggerEvent(nodeName, mode string, msg Message) *types.TriggerEvent {
	eventID := msg.ID
	if mode == "stream" {
		eventID = msg.Stream + "/" + msg.ID
	}
	if eventID == "" {
		eventID = msg.Channel + "/" + fmt.Sprint(time.Now().UnixNano())
	}
	event := &types.TriggerEvent{
		ID:     eventID,
		Kind:   "redis",
		Source: nodeName,
		Time:   msg.Time,
		Data: map[string]any{
			"mode":    mode,
			"stream":  msg.Stream,
			"channel": msg.Channel,
			"values":  msg.Values,
			"payload": string(msg.Payload),
		},
		Raw: msg.Payload,
	}
	if event.Time.IsZero() {
		event.Time = time.Now()
	}
	return event
}

// admitRedisMessage admits one delivered message through the entry-seed path
// and reports whether it is finished with.
//
// Only a complete admission — accepted, duplicate, queued or conflict — is
// finished with. What an unfinished message means depends on the mode, and the
// two are not interchangeable:
//
//   - stream: the entry is left UNACKNOWLEDGED. It stays pending and the
//     consumer group's reclaim hands it back later, so the trigger gives up the
//     message to a redelivery rather than dropping it. The bounded retry around
//     a transport failure is what keeps a control plane that is down from
//     parking this consumer on one message forever.
//   - pub/sub: there is no acknowledgement and no redelivery. An unfinished
//     message is DROPPED, and the log line is the only record of it — which is
//     the same contract a refused firing has on the schedule-driven triggers.
func admitRedisMessage(ctx context.Context, in *types.TriggerActivateInput, mode string, msg Message, event *types.TriggerEvent) bool {
	rt, ok := in.Runtime.(types.EntrySeedRuntime)
	if !ok {
		// seedadmit.Enabled proved the capability; fail closed rather than
		// fall back onto Emit, which this runtime cannot serve.
		return false
	}
	req := seedadmit.NewRequest(in, seedadmit.KindRedis, redisFireID(mode, msg, event), event)
	result, err := seedadmit.Admit(ctx, rt, req, admitRetry)
	disposition := "leaving it for redelivery"
	if mode == "pubsub" {
		disposition = "the message is dropped"
	}
	switch result {
	case seedadmit.Admitted:
		return true
	case seedadmit.Refused:
		// A refusal is a decision, not a fault: the workflow is at its own
		// concurrency limit and nothing was persisted. Nothing durable recorded
		// the attempt, so this line is the only evidence it happened — and the
		// rate at which it repeats is how an operator sees that the trigger is
		// feeding a workflow that cannot keep up.
		slog.Warn("redis trigger message was refused; "+disposition,
			"workflow_id", in.WorkflowID,
			"node", in.NodeName,
			"mode", mode,
			"message", msg.ID,
			"fire_key", req.AdmissionKey)
		return false
	default:
		slog.Warn("redis trigger message admission failed; "+disposition,
			"workflow_id", in.WorkflowID,
			"node", in.NodeName,
			"mode", mode,
			"message", msg.ID,
			"fire_key", req.AdmissionKey,
			"err", err)
		return false
	}
}

// redisFireID is the fire-key id of one delivered message.
//
// A stream entry ID is unique within its stream and the stream name makes it
// unique across the deployment, so the pair is a faithful identity: the same
// entry reclaimed by another consumer produces the same key and is admitted
// once. A pub/sub delivery has no such identity — the same payload published
// twice is two messages to Redis and one key here — so its key is a hash of the
// channel and payload bucketed to the second, which merges only what a
// subscriber cannot itself tell apart (spec §3).
func redisFireID(mode string, msg Message, event *types.TriggerEvent) string {
	if mode == "stream" {
		return "stream/" + msg.Stream + "/" + msg.ID
	}
	sum := sha256.Sum256(append(append([]byte(nil), msg.Channel...), msg.Payload...))
	return fmt.Sprintf("pubsub/%s/%d", hex.EncodeToString(sum[:]), event.Time.Unix())
}

// ackMessage tells the consumer the entry is done with. The capability is
// discovered rather than required, exactly as the kafka trigger discovers
// messageCommitter: pub/sub has nothing to acknowledge, and the scripted
// consumers the tests inject implement only Messages and Close.
func ackMessage(ctx context.Context, consumer Consumer, msg Message) {
	acker, ok := consumer.(messageAcker)
	if !ok {
		return
	}
	// A failed ack is not worth stopping for: the entry stays pending and the
	// reclaim loop hands it back later, which is the same path a crash takes.
	_ = acker.Ack(ctx, msg)
}

// mergedSupplyContent flattens the node's supplies into one lookup map. It is a
// deliberate copy of the kafka trigger's function of the same name rather than
// a shared helper: that one is unexported, and the two triggers read different
// keys out of the result, so a shared version would have to be an exported
// utility that nothing else wants.
//
// Later supplies win on a key collision, which only matters when a node is
// given two supplies that both carry credentials — a configuration mistake this
// resolves quietly rather than failing activation over.
func mergedSupplyContent(supplies map[string]any) map[string]any {
	if len(supplies) == 0 {
		return nil
	}
	merged := map[string]any{}
	for _, value := range supplies {
		content, ok := value.(map[string]any)
		if !ok {
			continue
		}
		for key, item := range content {
			merged[key] = item
		}
	}
	if len(merged) == 0 {
		return nil
	}
	return merged
}

func configFromParams(params map[string]any, supply map[string]any) (ConsumerConfig, error) {
	cfg := ConsumerConfig{
		Addr:        cast.ToString(params["addr"]),
		Mode:        cast.ToString(params["mode"]),
		Stream:      cast.ToString(params["stream"]),
		Group:       cast.ToString(params["group"]),
		Channel:     cast.ToString(params["channel"]),
		MaxInflight: conv.PositiveInt(params["max_inflight"], defaultTriggerMaxInflight),
	}
	if err := applyTuningParams(&cfg, params["tuning"]); err != nil {
		return ConsumerConfig{}, err
	}
	// Credentials come from the supply only. Reading them from params as well
	// would give an operator a way to put a password into the definition the
	// platform stores and hashes, which is the thing keeping them out of the
	// param surface is meant to prevent.
	cfg.Username = cast.ToString(supply["username"])
	cfg.Password = cast.ToString(supply["password"])

	if cfg.Mode == "" {
		cfg.Mode = "stream"
	}
	if cfg.Addr == "" {
		return ConsumerConfig{}, fmt.Errorf("redis addr is required")
	}
	if cfg.StartID == "" {
		// "$" means only entries added after the group is created. Starting at
		// "0" instead would replay the whole stream the first time a workflow
		// is activated, which for a long-lived stream is a flood nobody asked
		// for; an operator who wants that can set start_id explicitly.
		cfg.StartID = "$"
	}
	if cfg.ClaimMinIdle <= 0 {
		cfg.ClaimMinIdle = time.Minute
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 10 * time.Second
	}
	switch cfg.Mode {
	case "stream":
		if cfg.Stream == "" || cfg.Group == "" {
			return ConsumerConfig{}, fmt.Errorf("redis stream and group are required")
		}
	case "pubsub":
		if cfg.Channel == "" {
			return ConsumerConfig{}, fmt.Errorf("redis pubsub channel is required")
		}
	default:
		return ConsumerConfig{}, fmt.Errorf("unsupported redis mode %q", cfg.Mode)
	}
	return cfg, nil
}

// applyTuningParams reads the optional tuning object. A tuning key that is
// present but not an object is an error rather than an ignored value: silently
// dropping it would leave a trigger running with defaults an operator believes
// they overrode.
func applyTuningParams(cfg *ConsumerConfig, raw any) error {
	if raw == nil {
		return nil
	}
	tuning, ok := raw.(map[string]any)
	if !ok {
		return fmt.Errorf("redis tuning must be an object, got %T", raw)
	}
	cfg.DB = conv.PositiveInt(tuning["db"], 0)
	cfg.Consumer = cast.ToString(tuning["consumer"])
	cfg.StartID = cast.ToString(tuning["start_id"])
	cfg.PayloadField = cast.ToString(tuning["payload_field"])
	// Every knob here is optional, so an absent key keeps the caller's default
	// rather than being rejected. conv.PositiveDuration treats "missing" as an
	// error, which is right for a required duration and wrong for these, hence
	// the presence check before each call.
	if raw, ok := tuning["claim_min_idle"]; ok {
		claimMinIdle, err := conv.PositiveDuration(raw)
		if err != nil {
			return fmt.Errorf("redis tuning claim_min_idle: %w", err)
		}
		cfg.ClaimMinIdle = claimMinIdle
	}
	if raw, ok := tuning["dial_timeout"]; ok {
		dialTimeout, err := conv.PositiveDuration(raw)
		if err != nil {
			return fmt.Errorf("redis tuning dial_timeout: %w", err)
		}
		cfg.DialTimeout = dialTimeout
	}
	return nil
}
