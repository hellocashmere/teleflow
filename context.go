package teleflow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/hellocashmere/teleflow/storage"
	tele "gopkg.in/telebot.v4"
)

var (
	ErrDataKeyEmpty = errors.New("flow: data key cannot be empty")
	ErrInvalidValue = errors.New("flow: invalid value")
)

// Context exposes session data, transitions, and message operations during one step callback.
//
// Message operations use the supplied [tele.Context] for the bot and current update.
// A successful send or edit is visible in Telegram before the updated session state is persisted.
// Data changes are persisted only after the handler returns a valid transition without an error and the state write succeeds.
// Setters and [Context.Delete] return [ErrDataKeyEmpty] when given an empty key.
type Context interface {
	// Send sends a message to the current recipient and remembers it as the flow message.
	Send(tele.Context, interface{}, ...interface{}) error

	// Reply replies to the current update's message and remembers the reply.
	// It returns [tele.ErrBadContext] if the update has no message.
	Reply(tele.Context, interface{}, ...interface{}) error

	// Edit edits the remembered message, even when the current update is a different message.
	// A string edits the caption of captioned media. It returns [ErrNoFlowMessage]
	// if no message is remembered.
	Edit(tele.Context, interface{}, ...interface{}) error

	// EditCaption edits the remembered message's caption.
	// It returns [ErrNoFlowMessage] if no message is remembered.
	EditCaption(tele.Context, string, ...interface{}) error

	// EditOrSend edits the remembered message. If none exists, it edits and remembers
	// the callback or inline message, or sends and remembers a new message for other updates.
	// An edit failure does not trigger a send.
	EditOrSend(tele.Context, interface{}, ...interface{}) error

	// EditOrReply edits the remembered message or replies to the current update
	// and remembers the reply when no message is remembered.
	EditOrReply(tele.Context, interface{}, ...interface{}) error

	// SendAlbum sends an album without changing the remembered message.
	SendAlbum(tele.Context, tele.Album, ...interface{}) ([]tele.Message, error)

	// DeleteMessage deletes the remembered message and clears it from the flow state.
	// It returns [ErrNoFlowMessage] if no message is remembered.
	DeleteMessage(tele.Context) error

	// SetString stores a string under the key.
	SetString(string, string) error

	// SetBool stores a boolean under the key.
	SetBool(string, bool) error

	// SetInt stores an int value normalized to int64.
	SetInt(string, int) error

	// SetInt32 stores an int32 value normalized to int64.
	SetInt32(string, int32) error

	// SetInt64 stores an int64 under the key.
	SetInt64(string, int64) error

	// SetFloat32 stores a finite float32 value normalized to float64.
	// It returns [ErrInvalidValue] for NaN or infinity.
	SetFloat32(string, float32) error

	// SetFloat64 stores a finite float64 under the key.
	// It returns [ErrInvalidValue] for NaN or infinity.
	SetFloat64(string, float64) error

	// SetDuration stores a [time.Duration] as an int64 nanosecond count.
	SetDuration(string, time.Duration) error

	// SetTime stores a [time.Time] in RFC3339Nano format.
	SetTime(string, time.Time) error

	// Delete removes the value stored under the key.
	// It returns [ErrDataKeyEmpty] for an empty key and succeeds when the key is absent.
	Delete(string) error

	// Has reports whether the key exists in the current flow data.
	Has(string) bool

	// GetString returns the stored string and reports whether the key exists with that type.
	GetString(string) (string, bool)

	// GetBool returns the stored boolean and reports whether the key exists with that type.
	GetBool(string) (bool, bool)

	// GetInt returns the stored integer and reports whether it exists and fits in an int.
	GetInt(string) (int, bool)

	// GetInt32 returns the stored integer and reports whether it exists and fits in an int32.
	GetInt32(string) (int32, bool)

	// GetInt64 returns the stored int64 and reports whether the key exists with that type.
	GetInt64(string) (int64, bool)

	// GetFloat32 returns the stored number and reports whether it exists and converts without overflow or underflow.
	GetFloat32(string) (float32, bool)

	// GetFloat64 returns the stored float64 and reports whether the key exists with that type.
	GetFloat64(string) (float64, bool)

	// GetDuration returns the stored duration and reports whether the key exists with that type.
	GetDuration(string) (time.Duration, bool)

	// GetTime returns the stored time and reports whether the key contains a valid RFC3339Nano value.
	GetTime(string) (time.Time, bool)

	// Current returns the step whose handler is running.
	Current() string

	// Depth returns the number of retained history entries at the start of the handler call.
	Depth() int

	// CanBack reports whether a previous history entry existed at the start of the handler call.
	CanBack() bool

	// Step returns the active step recorded in the working session state.
	Step() string

	// Next requests the next defined step.
	// On the last step, successful handling completes the flow and removes the session state.
	Next() StepResult

	// Back requests the previous retained history entry.
	// At the first retained entry, the flow stays on the current step.
	Back() StepResult

	// Go requests the named step.
	// Handling returns [ErrTargetStepNotFound] when the flow has no step with that name.
	Go(string) StepResult

	// Stay requests no step change.
	// Successful handling persists any data changes.
	Stay() StepResult
}

// nativeContext implements [Context].
type nativeContext struct {
	state   *runtimeState
	current string
	depth   int
	canBack bool
	target  string
}

// SetString stores value under k. It returns [ErrDataKeyEmpty] when k is empty.
func (c *nativeContext) SetString(k string, value string) error {
	return c.set(k, value)
}

// SetBool stores value under k. It returns [ErrDataKeyEmpty] when k is empty.
func (c *nativeContext) SetBool(k string, value bool) error {
	return c.set(k, value)
}

// SetInt stores value under k as an int64. It returns [ErrDataKeyEmpty] when k is empty.
func (c *nativeContext) SetInt(k string, value int) error {
	return c.SetInt64(k, int64(value))
}

// SetInt32 stores value under k as an int64. It returns [ErrDataKeyEmpty] when k is empty.
func (c *nativeContext) SetInt32(k string, value int32) error {
	return c.SetInt64(k, int64(value))
}

// SetInt64 stores value under k. It returns [ErrDataKeyEmpty] when k is empty.
func (c *nativeContext) SetInt64(k string, value int64) error {
	return c.set(k, value)
}

// SetFloat32 stores value under k as a float64. It returns [ErrDataKeyEmpty] when k is empty
// and [ErrInvalidValue] when value is NaN or infinite.
func (c *nativeContext) SetFloat32(k string, value float32) error {
	return c.SetFloat64(k, float64(value))
}

// SetFloat64 stores value under k. It returns [ErrDataKeyEmpty] when k is empty
// and [ErrInvalidValue] when value is NaN or infinite.
func (c *nativeContext) SetFloat64(k string, value float64) error {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return ErrInvalidValue
	}
	return c.set(k, value)
}

// SetDuration stores value under k as an int64 nanosecond count.
// It returns [ErrDataKeyEmpty] when k is empty.
func (c *nativeContext) SetDuration(k string, value time.Duration) error {
	return c.SetInt64(k, int64(value))
}

// SetTime stores value under k in RFC3339Nano format.
// It returns [ErrDataKeyEmpty] when k is empty.
func (c *nativeContext) SetTime(k string, value time.Time) error {
	return c.SetString(k, value.Format(time.RFC3339Nano))
}

// Delete removes the value stored under k. It returns [ErrDataKeyEmpty] when k is empty
// and succeeds when the key is absent.
func (c *nativeContext) Delete(k string) error {
	if k == "" {
		return ErrDataKeyEmpty
	}
	delete(c.state.Data, k)
	return nil
}

// Has reports whether k exists in the flow data.
func (c *nativeContext) Has(k string) bool {
	_, ok := c.state.Data[k]
	return ok
}

// GetString returns the string stored under k and reports whether it exists with that type.
func (c *nativeContext) GetString(k string) (string, bool) {
	var value string
	ok := c.decode(k, &value)
	return value, ok
}

// GetBool returns the boolean stored under k and reports whether it exists with that type.
func (c *nativeContext) GetBool(k string) (bool, bool) {
	var value bool
	ok := c.decode(k, &value)
	return value, ok
}

// GetInt returns the integer stored under k if it fits in an int.
// It reports false when the key is absent, has another type, or the value is out of range.
func (c *nativeContext) GetInt(k string) (int, bool) {
	value, ok := c.GetInt64(k)
	if !ok {
		return 0, false
	}
	if strconv.IntSize == 32 && (value < math.MinInt32 || value > math.MaxInt32) {
		return 0, false
	}
	return int(value), true
}

// GetInt32 returns the integer stored under k if it fits in an int32.
// It reports false when the key is absent, has another type, or the value is out of range.
func (c *nativeContext) GetInt32(k string) (int32, bool) {
	value, ok := c.GetInt64(k)
	if !ok || value < math.MinInt32 || value > math.MaxInt32 {
		return 0, false
	}
	return int32(value), true
}

// GetInt64 returns the int64 stored under k and reports whether it exists with that type.
func (c *nativeContext) GetInt64(k string) (int64, bool) {
	var value int64
	ok := c.decode(k, &value)
	return value, ok
}

// GetFloat32 returns the number stored under k if it converts to a finite float32
// without overflow or underflow. It reports false when the key is absent, has another
// type, or the value is out of range.
func (c *nativeContext) GetFloat32(k string) (float32, bool) {
	value, ok := c.GetFloat64(k)
	if !ok || value < -math.MaxFloat32 || value > math.MaxFloat32 {
		return 0, false
	}
	converted := float32(value)
	if value != 0 && converted == 0 {
		return 0, false
	}
	return converted, true
}

// GetFloat64 returns the float64 stored under k and reports whether it exists with that type.
func (c *nativeContext) GetFloat64(k string) (float64, bool) {
	var value float64
	ok := c.decode(k, &value)
	return value, ok
}

func (c *nativeContext) decode(k string, dst any) bool {
	value, ok := c.state.Data[k]
	if !ok {
		return false
	}
	return json.Unmarshal(value, dst) == nil
}

// GetDuration returns the duration stored under k and reports whether it exists as an int64.
func (c *nativeContext) GetDuration(k string) (time.Duration, bool) {
	value, ok := c.GetInt64(k)
	return time.Duration(value), ok
}

// GetTime returns the RFC3339Nano time stored under k.
func (c *nativeContext) GetTime(k string) (time.Time, bool) {
	value, ok := c.GetString(k)
	if !ok {
		return time.Time{}, false
	}

	parsed, err := time.Parse(time.RFC3339Nano, value)
	return parsed, err == nil
}

// Current returns the step active when this callback context was created.
func (c *nativeContext) Current() string {
	return c.current
}

// Depth returns the number of entries in the bounded history.
func (c *nativeContext) Depth() int {
	return c.depth
}

// CanBack reports whether the flow has a previous step.
func (c *nativeContext) CanBack() bool {
	return c.canBack
}

// Step returns the active step in the runtime state.
func (c *nativeContext) Step() string {
	return c.state.CurrentStep
}

// Next requests the next step.
func (c *nativeContext) Next() StepResult {
	return stepNext
}

// Back requests the previous step.
func (c *nativeContext) Back() StepResult {
	return stepBack
}

// Go requests the named step.
func (c *nativeContext) Go(step string) StepResult {
	c.target = step
	return stepGo
}

// Stay keeps the current step.
func (c *nativeContext) Stay() StepResult {
	return stepStay
}

// Back returns to the preceding step of the expected active flow.
// It ignores callbacks from another flow, step, or message.
func (b *bus) Back(
	ctx context.Context,
	c tele.Context,
	flowName string,
	stepName string,
) (BackResult, error) {
	if b.store == nil {
		return BackIgnored, ErrStorageNil
	}
	if c == nil || c.Callback() == nil {
		return BackIgnored, ErrBackCallbackRequired
	}
	if flowName == "" {
		return BackIgnored, ErrBackExpectationEmpty
	}

	key, err := sessionKey(c)
	if err != nil {
		return BackIgnored, err
	}

	unlock := b.lockFor(key)
	defer unlock()

	value, err := b.store.Get(ctx, key)
	if errors.Is(err, storage.ErrKeyNotFound) {
		return BackIgnored, nil
	}
	if err != nil {
		return BackIgnored, fmt.Errorf("flow: get stored state for back: %w", err)
	}

	state, err := decodeRuntime(value)
	if err != nil {
		return BackIgnored, fmt.Errorf("flow: decode stored state for back: %w", err)
	}
	f, err := b.definitionFor(state)
	if err != nil {
		return BackIgnored, err
	}
	if b.expired(state, f) {
		if err := b.store.Delete(ctx, key); err != nil {
			return BackIgnored, fmt.Errorf("flow: delete expired state: %w", err)
		}
		return BackIgnored, ErrExpired
	}

	callbackID, callbackChatID := c.Callback().MessageSig()
	flowMatches := state.FlowName == flowName
	if strings.HasSuffix(flowName, "*") {
		flowMatches = strings.HasPrefix(state.FlowName, strings.TrimSuffix(flowName, "*"))
	}
	if state.Message == nil ||
		!flowMatches ||
		(stepName != "" && state.CurrentStep != stepName) ||
		state.Message.MessageID != callbackID ||
		state.Message.ChatID != callbackChatID {
		return BackIgnored, nil
	}
	if updateID := c.Update().ID; updateID > 0 && updateID <= state.LastUpdateID {
		return BackIgnored, nil
	}
	if len(state.History) <= 1 {
		if err := b.store.Delete(ctx, key); err != nil {
			return BackIgnored, fmt.Errorf("flow: cancel first step: %w", err)
		}
		return BackAtStart, nil
	}

	state.History = state.History[:len(state.History)-1]
	state.CurrentStep = state.History[len(state.History)-1]
	state.PendingBegin = true
	state.LastActivity = b.currentTime()
	state.LastUpdateID = c.Update().ID
	if err := b.persist(ctx, key, state, f.idleTimeout); err != nil {
		return BackIgnored, err
	}
	if err := b.resumeBegin(ctx, key, c, state, f); err != nil {
		return BackIgnored, err
	}
	return BackMoved, nil
}

// set encodes value as JSON and stores it under k.
// It returns [ErrDataKeyEmpty] when k is empty and [ErrInvalidValue] when value cannot be encoded.
func (c *nativeContext) set(k string, value any) error {
	if k == "" {
		return ErrDataKeyEmpty
	}

	encoded, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidValue, err)
	}

	if c.state.Data == nil {
		c.state.Data = make(map[string]json.RawMessage)
	}

	c.state.Data[k] = encoded
	return nil
}
