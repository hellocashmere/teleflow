package teleflow

import (
	"errors"
	"fmt"

	tele "gopkg.in/telebot.v4"
)

var (
	ErrNoFlowMessage = errors.New("flow: no message is associated with this session")
	ErrNoMessageBot  = errors.New("flow: telebot context has no bot")
)

// Message stores the address of the flow's current message and whether its
// content supports captions. HasCaption may be true when the caption is empty.
type Message struct {
	tele.StoredMessage

	HasCaption bool `json:"has_caption,omitempty"`
}

// messageContext tracks the flow message while retaining Telebot behavior.
type messageContext struct {
	tele.Context
	flow *nativeContext
}

func (c messageContext) Send(what interface{}, opts ...interface{}) error {
	return c.flow.Send(c.Context, what, opts...)
}

func (c messageContext) Reply(what interface{}, opts ...interface{}) error {
	return c.flow.Reply(c.Context, what, opts...)
}

func (c messageContext) Edit(what interface{}, opts ...interface{}) error {
	if c.flow.state.Message != nil {
		return c.flow.Edit(c.Context, what, opts...)
	}

	if err := c.Context.Edit(what, opts...); err != nil {
		return err
	}
	c.flow.rememberCurrentTarget(c.Context, what, messageHasCaption(c.Context.Message()))
	return nil
}

func (c messageContext) EditCaption(caption string, opts ...interface{}) error {
	if c.flow.state.Message != nil {
		return c.flow.EditCaption(c.Context, caption, opts...)
	}

	if err := c.Context.EditCaption(caption, opts...); err != nil {
		return err
	}
	c.flow.rememberCurrentTarget(c.Context, caption, true)
	return nil
}

func (c messageContext) EditOrSend(what interface{}, opts ...interface{}) error {
	return c.flow.EditOrSend(c.Context, what, opts...)
}

func (c messageContext) EditOrReply(what interface{}, opts ...interface{}) error {
	if c.flow.state.Message != nil {
		return c.flow.Edit(c.Context, what, opts...)
	}

	err := c.Context.Edit(what, opts...)
	if err == nil {
		c.flow.rememberCurrentTarget(c.Context, what, messageHasCaption(c.Context.Message()))
		return nil
	}
	if err != tele.ErrBadContext {
		return err
	}
	return c.flow.Reply(c.Context, what, opts...)
}

// Send sends a message to the current recipient and remembers it as the flow message.
// The telebot context supplies the bot, recipient, and message thread.
func (fc *nativeContext) Send(c tele.Context, what interface{}, opts ...interface{}) error {
	if err := hasMessage(c); err != nil {
		return err
	}

	msg, err := c.Bot().Send(c.Recipient(), what, toOpts(c, opts)...)
	if err != nil {
		return err
	}
	return fc.setMessage(msg)
}

// Reply replies to the current update's message and remembers the reply as the flow message.
// It returns [tele.ErrBadContext] when the update has no message to reply to.
func (fc *nativeContext) Reply(c tele.Context, what interface{}, opts ...interface{}) error {
	if err := hasMessage(c); err != nil {
		return err
	}
	if c.Message() == nil {
		return tele.ErrBadContext
	}

	msg, err := c.Bot().Reply(c.Message(), what, toOpts(c, opts)...)
	if err != nil {
		return err
	}
	return fc.setMessage(msg)
}

// Edit edits the remembered flow message, even when the current update is a different message.
// A string edits the caption when the remembered message contains captioned media.
// It returns [ErrNoFlowMessage] when the flow has no remembered message.
func (fc *nativeContext) Edit(c tele.Context, what interface{}, opts ...interface{}) error {
	if err := hasMessage(c); err != nil {
		return err
	}
	if fc.state.Message == nil {
		return ErrNoFlowMessage
	}

	return fc.editTarget(c, fc.state.Message, fc.state.Message.HasCaption, what, opts...)
}

// EditCaption edits the remembered flow message's caption explicitly.
// It returns [ErrNoFlowMessage] when the flow has no remembered message.
func (fc *nativeContext) EditCaption(c tele.Context, caption string, opts ...interface{}) error {
	if err := hasMessage(c); err != nil {
		return err
	}
	if fc.state.Message == nil {
		return ErrNoFlowMessage
	}

	_, err := c.Bot().EditCaption(fc.state.Message, caption, opts...)
	if err == nil {
		fc.state.Message.HasCaption = true
	}
	return err
}

// EditOrSend edits the remembered flow message when one exists.
// Otherwise it edits and remembers the callback or inline message, or sends and
// remembers a new message for other updates. Edit failures do not trigger a send.
func (fc *nativeContext) EditOrSend(c tele.Context, what interface{}, opts ...interface{}) error {
	if fc.state.Message != nil {
		return fc.Edit(c, what, opts...)
	}

	if err := hasMessage(c); err != nil {
		return err
	}

	// Callback updates identify the existing bot message to edit and remember.
	if callback := c.Callback(); callback != nil {
		if !callback.IsInline() && callback.Message == nil {
			return tele.ErrBadContext
		}

		id, chatID := callback.MessageSig()

		hasCaption := messageHasCaption(callback.Message)
		if err := fc.editTarget(c, callback, hasCaption, what, opts...); err != nil {
			return err
		}

		fc.state.Message = &Message{
			StoredMessage: tele.StoredMessage{
				MessageID: id,
				ChatID:    chatID,
			},
			HasCaption: captionAfterEdit(hasCaption, what),
		}
		return nil
	}

	// Inline results also identify an existing message, addressed by its inline message ID.
	if inline := c.InlineResult(); inline != nil {
		id, chatID := inline.MessageSig()
		if id == "" {
			return tele.ErrBadContext
		}
		if err := fc.editTarget(c, inline, false, what, opts...); err != nil {
			return err
		}

		fc.state.Message = &Message{
			StoredMessage: tele.StoredMessage{
				MessageID: id,
				ChatID:    chatID,
			},
			HasCaption: captionAfterEdit(false, what),
		}
		return nil
	}

	return fc.Send(c, what, opts...)
}

// EditOrReply edits the remembered flow message when one exists.
// Otherwise it replies to the current update and remembers the reply.
func (fc *nativeContext) EditOrReply(c tele.Context, what interface{}, opts ...interface{}) error {
	if fc.state.Message != nil {
		return fc.Edit(c, what, opts...)
	}
	return fc.Reply(c, what, opts...)
}

func (fc *nativeContext) rememberCurrentTarget(c tele.Context, what interface{}, hasCaption bool) {
	if callback := c.Callback(); callback != nil {
		if !callback.IsInline() && callback.Message == nil {
			return
		}
		id, chatID := callback.MessageSig()
		if id == "" {
			return
		}
		fc.state.Message = &Message{
			StoredMessage: tele.StoredMessage{MessageID: id, ChatID: chatID},
			HasCaption:    captionAfterEdit(hasCaption, what),
		}
		return
	}

	inline := c.InlineResult()
	if inline == nil {
		return
	}
	id, chatID := inline.MessageSig()
	if id == "" {
		return
	}
	fc.state.Message = &Message{
		StoredMessage: tele.StoredMessage{MessageID: id, ChatID: chatID},
		HasCaption:    captionAfterEdit(false, what),
	}
}

// SendAlbum sends an album to the current recipient without changing the remembered flow message.
func (fc *nativeContext) SendAlbum(c tele.Context, album tele.Album, opts ...interface{}) ([]tele.Message, error) {
	if err := hasMessage(c); err != nil {
		return nil, err
	}
	return c.Bot().SendAlbum(c.Recipient(), album, toOpts(c, opts)...)
}

// DeleteMessage deletes the remembered flow message and clears it from the flow state.
// It returns [ErrNoFlowMessage] when the flow has no remembered message.
func (fc *nativeContext) DeleteMessage(c tele.Context) error {
	if err := hasMessage(c); err != nil {
		return err
	}

	if fc.state.Message == nil {
		return ErrNoFlowMessage
	}

	if err := c.Bot().Delete(fc.state.Message); err != nil {
		return err
	}

	fc.state.Message = nil
	return nil
}

func (fc *nativeContext) editTarget(c tele.Context, target tele.Editable, hasCaption bool, what interface{}, opts ...interface{}) error {
	var (
		msg *tele.Message
		err error
	)

	if caption, ok := what.(string); ok && hasCaption {
		msg, err = c.Bot().EditCaption(target, caption, opts...)
	} else {
		msg, err = c.Bot().Edit(target, what, opts...)
	}
	if err != nil {
		return err
	}

	if fc.state.Message != nil {
		fc.state.Message.HasCaption = captionAfterEdit(hasCaption, what)
		if msg != nil && messageHasCaption(msg) {
			fc.state.Message.HasCaption = true
		}
	}
	return nil
}

func (fc *nativeContext) setMessage(msg *tele.Message) error {
	if msg == nil || msg.Chat == nil || msg.ID == 0 {
		return fmt.Errorf("flow: send returned no message: %w", ErrNoFlowMessage)
	}
	id, chatID := msg.MessageSig()
	fc.state.Message = &Message{
		StoredMessage: tele.StoredMessage{
			MessageID: id,
			ChatID:    chatID,
		},
		HasCaption: messageHasCaption(msg),
	}
	return nil
}

func messageHasCaption(msg *tele.Message) bool {
	return msg != nil &&
		(msg.Photo != nil ||
			msg.Video != nil ||
			msg.Animation != nil ||
			msg.Audio != nil ||
			msg.Document != nil ||
			msg.Voice != nil)
}

func captionAfterEdit(previous bool, what interface{}) bool {
	switch what.(type) {
	case *tele.ReplyMarkup:
		return previous
	case string:
		return previous
	case *tele.Photo, *tele.Video, *tele.Animation, *tele.Audio, *tele.Document, *tele.Voice:
		return true
	default:
		return false
	}
}

func hasMessage(c tele.Context) error {
	if c == nil || c.Bot() == nil {
		return ErrNoMessageBot
	}
	return nil
}

func toOpts(c tele.Context, opts []interface{}) []interface{} {
	if c.ThreadID() == 0 {
		return opts
	}
	for _, opt := range opts {
		if option, ok := opt.(tele.Option); ok && option == tele.IgnoreThread {
			return opts
		}
	}
	return append(opts, &tele.Topic{
		ThreadID: c.ThreadID(),
	})
}
