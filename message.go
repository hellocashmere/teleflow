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

// MessageContext adds operations on the message associated with a flow session.
// The tele.Context argument supplies the bot and the current chat or update.
type MessageContext interface {
	Context

	// Send sends a new message and makes it the session's message.
	Send(tele.Context, interface{}, ...interface{}) error
	// Reply replies to the current update and makes the reply the session's message.
	Reply(tele.Context, interface{}, ...interface{}) error
	// Edit edits the session's message. A string edits the caption of captioned media.
	Edit(tele.Context, interface{}, ...interface{}) error
	// EditCaption explicitly edits the session message's caption.
	EditCaption(tele.Context, string, ...interface{}) error
	// EditOrSend edits the session's message, or establishes one from the current update.
	EditOrSend(tele.Context, interface{}, ...interface{}) error
	// EditOrReply edits the session's message, or replies to the current update.
	EditOrReply(tele.Context, interface{}, ...interface{}) error
	// SendAlbum sends an album without changing the session's message.
	SendAlbum(tele.Context, tele.Album, ...interface{}) ([]tele.Message, error)
	// DeleteMessage deletes the session's message and clears its saved address.
	DeleteMessage(tele.Context) error
}

type messageKind string

const (
	messageKindText    messageKind = "text"
	messageKindCaption messageKind = "caption"
	messageKindOther   messageKind = "other"
)

type flowMessage struct {
	ID     string      `json:"id"`
	ChatID int64       `json:"chat_id"`
	Kind   messageKind `json:"kind"`
}

func (m flowMessage) editable() tele.StoredMessage {
	return tele.StoredMessage{MessageID: m.ID, ChatID: m.ChatID}
}

type nativeMessageContext struct {
	*nativeContext
}

func (fc *nativeMessageContext) Send(c tele.Context, what interface{}, opts ...interface{}) error {
	if err := checkMessageBot(c); err != nil {
		return err
	}

	msg, err := c.Bot().Send(c.Recipient(), what, messageOptions(c, opts)...)
	if err != nil {
		return err
	}
	return fc.remember(msg)
}

func (fc *nativeMessageContext) Reply(c tele.Context, what interface{}, opts ...interface{}) error {
	if err := checkMessageBot(c); err != nil {
		return err
	}
	if c.Message() == nil {
		return tele.ErrBadContext
	}

	msg, err := c.Bot().Reply(c.Message(), what, messageOptions(c, opts)...)
	if err != nil {
		return err
	}
	return fc.remember(msg)
}

func (fc *nativeMessageContext) Edit(c tele.Context, what interface{}, opts ...interface{}) error {
	if err := checkMessageBot(c); err != nil {
		return err
	}
	if fc.state.Message == nil {
		return ErrNoFlowMessage
	}

	target := fc.state.Message.editable()
	return fc.editTarget(c, target, fc.state.Message.Kind, what, opts...)
}

func (fc *nativeMessageContext) EditCaption(c tele.Context, caption string, opts ...interface{}) error {
	if err := checkMessageBot(c); err != nil {
		return err
	}
	if fc.state.Message == nil {
		return ErrNoFlowMessage
	}

	_, err := c.Bot().EditCaption(fc.state.Message.editable(), caption, opts...)
	if err == nil {
		fc.state.Message.Kind = messageKindCaption
	}
	return err
}

func (fc *nativeMessageContext) EditOrSend(c tele.Context, what interface{}, opts ...interface{}) error {
	if fc.state.Message != nil {
		return fc.Edit(c, what, opts...)
	}
	if err := checkMessageBot(c); err != nil {
		return err
	}

	if callback := c.Callback(); callback != nil {
		if !callback.IsInline() && callback.Message == nil {
			return tele.ErrBadContext
		}
		id, chatID := callback.MessageSig()
		if id == "" {
			return tele.ErrBadContext
		}
		kind := kindOfMessage(callback.Message)
		if err := fc.editTarget(c, callback, kind, what, opts...); err != nil {
			return err
		}
		fc.state.Message = &flowMessage{ID: id, ChatID: chatID, Kind: kindAfterEdit(kind, what)}
		return nil
	}
	if inline := c.InlineResult(); inline != nil {
		id, chatID := inline.MessageSig()
		if id == "" {
			return tele.ErrBadContext
		}
		if err := fc.editTarget(c, inline, messageKindOther, what, opts...); err != nil {
			return err
		}
		fc.state.Message = &flowMessage{ID: id, ChatID: chatID, Kind: kindAfterEdit(messageKindOther, what)}
		return nil
	}

	return fc.Send(c, what, opts...)
}

func (fc *nativeMessageContext) EditOrReply(c tele.Context, what interface{}, opts ...interface{}) error {
	if fc.state.Message != nil {
		return fc.Edit(c, what, opts...)
	}
	return fc.Reply(c, what, opts...)
}

func (fc *nativeMessageContext) SendAlbum(c tele.Context, album tele.Album, opts ...interface{}) ([]tele.Message, error) {
	if err := checkMessageBot(c); err != nil {
		return nil, err
	}
	return c.Bot().SendAlbum(c.Recipient(), album, messageOptions(c, opts)...)
}

func (fc *nativeMessageContext) DeleteMessage(c tele.Context) error {
	if err := checkMessageBot(c); err != nil {
		return err
	}
	if fc.state.Message == nil {
		return ErrNoFlowMessage
	}
	if err := c.Bot().Delete(fc.state.Message.editable()); err != nil {
		return err
	}
	fc.state.Message = nil
	return nil
}

func (fc *nativeMessageContext) editTarget(
	c tele.Context,
	target tele.Editable,
	kind messageKind,
	what interface{},
	opts ...interface{},
) error {
	var (
		msg *tele.Message
		err error
	)
	if caption, ok := what.(string); ok && kind == messageKindCaption {
		msg, err = c.Bot().EditCaption(target, caption, opts...)
	} else {
		msg, err = c.Bot().Edit(target, what, opts...)
	}
	if err != nil {
		return err
	}
	if fc.state.Message != nil {
		nextKind := kindAfterEdit(kind, what)
		if msg != nil {
			if observed := kindOfMessage(msg); observed != messageKindOther {
				nextKind = observed
			}
		}
		fc.state.Message.Kind = nextKind
	}
	return nil
}

func (fc *nativeMessageContext) remember(msg *tele.Message) error {
	if msg == nil || msg.Chat == nil || msg.ID == 0 {
		return fmt.Errorf("flow: send returned no message: %w", ErrNoFlowMessage)
	}
	id, chatID := msg.MessageSig()
	fc.state.Message = &flowMessage{ID: id, ChatID: chatID, Kind: kindOfMessage(msg)}
	return nil
}

func kindOfMessage(msg *tele.Message) messageKind {
	if msg == nil {
		return messageKindOther
	}
	if msg.Photo != nil || msg.Video != nil || msg.Animation != nil ||
		msg.Audio != nil || msg.Document != nil || msg.Voice != nil {
		return messageKindCaption
	}
	if msg.Text != "" {
		return messageKindText
	}
	return messageKindOther
}

func kindAfterEdit(previous messageKind, what interface{}) messageKind {
	switch what.(type) {
	case *tele.ReplyMarkup:
		return previous
	case string:
		if previous == messageKindCaption {
			return messageKindCaption
		}
		return messageKindText
	case *tele.Photo, *tele.Video, *tele.Animation, *tele.Audio, *tele.Document, *tele.Voice:
		return messageKindCaption
	default:
		return messageKindOther
	}
}

func checkMessageBot(c tele.Context) error {
	if c == nil || c.Bot() == nil {
		return ErrNoMessageBot
	}
	return nil
}

func messageOptions(c tele.Context, opts []interface{}) []interface{} {
	if c.ThreadID() == 0 {
		return opts
	}
	for _, opt := range opts {
		if option, ok := opt.(tele.Option); ok && option == tele.IgnoreThread {
			return opts
		}
	}
	return append(opts, &tele.Topic{ThreadID: c.ThreadID()})
}
