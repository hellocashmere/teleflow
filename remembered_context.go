package teleflow

import tele "gopkg.in/telebot.v4"

// rememberedContext lets existing Telebot handlers opt into editing the
// message stored by a flow while retaining the rest of tele.Context.
type rememberedContext struct {
	tele.Context
	flow Context
}

func (c rememberedContext) Edit(what interface{}, opts ...interface{}) error {
	return c.flow.Edit(c.Context, what, opts...)
}

func (c rememberedContext) EditCaption(caption string, opts ...interface{}) error {
	return c.flow.EditCaption(c.Context, caption, opts...)
}

func (c rememberedContext) EditOrSend(what interface{}, opts ...interface{}) error {
	return c.flow.EditOrSend(c.Context, what, opts...)
}

func (c rememberedContext) EditOrReply(what interface{}, opts ...interface{}) error {
	return c.flow.EditOrReply(c.Context, what, opts...)
}
