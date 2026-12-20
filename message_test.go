package teleflow

import (
	"context"
	"errors"
	"testing"

	"github.com/hellocashmere/teleflow/storage"
	tele "gopkg.in/telebot.v4"
)

type messageBotForTest struct {
	tele.API
	sends        int
	replies      int
	edits        int
	captionEdits int
	deletes      int
	albums       int
	editErr      error
	lastTarget   tele.Editable
	lastCaption  string
}

func (b *messageBotForTest) Send(_ tele.Recipient, what interface{}, _ ...interface{}) (*tele.Message, error) {
	b.sends++
	return sentMessageForTest(101+b.sends, what), nil
}

func (b *messageBotForTest) Reply(_ *tele.Message, what interface{}, _ ...interface{}) (*tele.Message, error) {
	b.replies++
	return sentMessageForTest(201+b.replies, what), nil
}

func (b *messageBotForTest) Edit(target tele.Editable, what interface{}, _ ...interface{}) (*tele.Message, error) {
	b.edits++
	b.lastTarget = target
	if b.editErr != nil {
		return nil, b.editErr
	}
	id, chatID := target.MessageSig()
	msg := sentMessageForTest(1, what)
	msg.Chat.ID = chatID
	if id == "5" {
		msg.ID = 5
	}
	return msg, nil
}

func (b *messageBotForTest) EditCaption(target tele.Editable, caption string, _ ...interface{}) (*tele.Message, error) {
	b.captionEdits++
	b.lastTarget = target
	b.lastCaption = caption
	if b.editErr != nil {
		return nil, b.editErr
	}
	return &tele.Message{ID: 5, Chat: &tele.Chat{ID: 20}, Photo: &tele.Photo{}, Caption: caption}, nil
}

func (b *messageBotForTest) Delete(target tele.Editable) error {
	b.deletes++
	b.lastTarget = target
	return nil
}

func (b *messageBotForTest) SendAlbum(_ tele.Recipient, _ tele.Album, _ ...interface{}) ([]tele.Message, error) {
	b.albums++
	return []tele.Message{{ID: 301}, {ID: 302}}, nil
}

func sentMessageForTest(id int, what interface{}) *tele.Message {
	msg := &tele.Message{ID: id, Chat: &tele.Chat{ID: 20}}
	switch value := what.(type) {
	case string:
		msg.Text = value
	case *tele.Photo:
		msg.Photo = value
	}
	return msg
}

func messageContextForTest(bot tele.API, updateID int, text string) tele.Context {
	return tele.NewContext(bot, tele.Update{
		ID: updateID,
		Message: &tele.Message{
			ID:     updateID,
			Sender: &tele.User{ID: 10},
			Chat:   &tele.Chat{ID: 20},
			Text:   text,
		},
	})
}

func callbackMessageContextForTest(bot tele.API) tele.Context {
	return tele.NewContext(bot, tele.Update{
		ID: 1,
		Callback: &tele.Callback{
			Sender: &tele.User{ID: 10},
			Message: &tele.Message{
				ID:     5,
				Sender: &tele.User{ID: 99},
				Chat:   &tele.Chat{ID: 20},
				Text:   "Start",
			},
		},
	})
}

func TestMessageContextAcrossUpdates(t *testing.T) {
	t.Parallel()

	store := storage.NewMemory()
	bot := &messageBotForTest{}
	start := callbackMessageContextForTest(bot)
	createFlow := func(bus Bus) *Flow {
		flow := bus.NewFlow(FlowConfig{Name: "photo-link", Version: 1})
		flow.StepMessageContext(
			"link",
			tele.OnText,
			func(_ context.Context, c tele.Context, fc MessageContext) error {
				return fc.EditOrSend(c, &tele.Photo{})
			},
			func(_ context.Context, c tele.Context, fc MessageContext) (StepResult, error) {
				if err := c.Delete(); err != nil {
					return fc.Stay(), err
				}
				return fc.Next(), fc.Edit(c, "Saved")
			},
		)
		if err := flow.Build(); err != nil {
			t.Fatalf("Build() error = %v", err)
		}
		return flow
	}

	firstBus := NewBus(store)
	if err := firstBus.Start(t.Context(), start, createFlow(firstBus)); err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	state := loadRuntimeForTest(t, store, start)
	if state.Message == nil || state.Message.ID != "5" || state.Message.Kind != messageKindCaption {
		t.Fatalf("saved message = %+v, want photo message 5", state.Message)
	}

	secondBus := NewBus(store)
	createFlow(secondBus)
	if err := secondBus.Handle(messageContextForTest(bot, 2, "trade URL")); err != nil {
		t.Fatalf("Handle() error = %v", err)
	}
	if bot.sends != 0 || bot.edits != 1 || bot.captionEdits != 1 || bot.deletes != 1 {
		t.Fatalf("bot calls: sends=%d edits=%d captionEdits=%d deletes=%d", bot.sends, bot.edits, bot.captionEdits, bot.deletes)
	}
	id, chatID := bot.lastTarget.MessageSig()
	if id != "5" || chatID != 20 || bot.lastCaption != "Saved" {
		t.Fatalf("edited target = %s/%d, caption = %q", id, chatID, bot.lastCaption)
	}
	assertRuntimeMissingForTest(t, store, start)
}

func TestMessageContextSendReplyAndAlbum(t *testing.T) {
	t.Parallel()

	bot := &messageBotForTest{}
	c := messageContextForTest(bot, 1, "input")
	fc := &nativeMessageContext{nativeContext: &nativeContext{state: &runtimeState{}}}
	if err := fc.Send(c, "first"); err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	if fc.state.Message.ID != "102" || fc.state.Message.Kind != messageKindText {
		t.Fatalf("message after Send = %+v", fc.state.Message)
	}
	if _, err := fc.SendAlbum(c, tele.Album{}); err != nil {
		t.Fatalf("SendAlbum() error = %v", err)
	}
	if fc.state.Message.ID != "102" {
		t.Fatalf("album changed message to %+v", fc.state.Message)
	}
	if err := fc.Reply(c, "second"); err != nil {
		t.Fatalf("Reply() error = %v", err)
	}
	if fc.state.Message.ID != "202" {
		t.Fatalf("reply did not replace message: %+v", fc.state.Message)
	}
	if err := fc.EditOrReply(c, "edited"); err != nil {
		t.Fatalf("EditOrReply() error = %v", err)
	}
	if bot.replies != 1 || bot.edits != 1 || bot.albums != 1 {
		t.Fatalf("bot calls: replies=%d edits=%d albums=%d", bot.replies, bot.edits, bot.albums)
	}
	if err := fc.DeleteMessage(c); err != nil {
		t.Fatalf("DeleteMessage() error = %v", err)
	}
	if fc.state.Message != nil {
		t.Fatalf("message after DeleteMessage = %+v", fc.state.Message)
	}
}

func TestMessageContextEditFailureDoesNotSend(t *testing.T) {
	t.Parallel()

	want := errors.New("edit failed")
	bot := &messageBotForTest{editErr: want}
	c := messageContextForTest(bot, 1, "input")
	fc := &nativeMessageContext{nativeContext: &nativeContext{
		state: &runtimeState{Message: &flowMessage{ID: "5", ChatID: 20, Kind: messageKindCaption}},
	}}
	if err := fc.EditOrSend(c, "Saved"); !errors.Is(err, want) {
		t.Fatalf("EditOrSend() error = %v, want %v", err, want)
	}
	if bot.sends != 0 || bot.captionEdits != 1 {
		t.Fatalf("bot calls: sends=%d captionEdits=%d", bot.sends, bot.captionEdits)
	}
}

func TestMessageContextEditOrSendFromText(t *testing.T) {
	t.Parallel()

	bot := &messageBotForTest{}
	fc := &nativeMessageContext{nativeContext: &nativeContext{state: &runtimeState{}}}
	if err := fc.EditOrSend(messageContextForTest(bot, 1, "input"), "Prompt"); err != nil {
		t.Fatalf("first EditOrSend() error = %v", err)
	}
	if fc.state.Message == nil || fc.state.Message.ID != "102" {
		t.Fatalf("message after first EditOrSend = %+v", fc.state.Message)
	}
	if err := fc.EditOrSend(messageContextForTest(bot, 2, "reply"), "Updated"); err != nil {
		t.Fatalf("second EditOrSend() error = %v", err)
	}
	if bot.sends != 1 || bot.edits != 1 {
		t.Fatalf("bot calls: sends=%d edits=%d", bot.sends, bot.edits)
	}
}

func TestMessageContextEditWithoutTarget(t *testing.T) {
	t.Parallel()

	bot := &messageBotForTest{}
	fc := &nativeMessageContext{nativeContext: &nativeContext{state: &runtimeState{}}}
	if err := fc.Edit(messageContextForTest(bot, 1, "input"), "Updated"); !errors.Is(err, ErrNoFlowMessage) {
		t.Fatalf("Edit() error = %v, want ErrNoFlowMessage", err)
	}
	if bot.sends != 0 || bot.edits != 0 {
		t.Fatalf("bot calls: sends=%d edits=%d", bot.sends, bot.edits)
	}
}
