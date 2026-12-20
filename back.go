package teleflow

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/hellocashmere/teleflow/storage"
	tele "gopkg.in/telebot.v4"
)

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
