# teleflow

[![Go Version](https://img.shields.io/github/go-mod/go-version/hellocashmere/teleflow)](https://go.dev/)
[![Go Reference](https://pkg.go.dev/badge/github.com/hellocashmere/teleflow.svg)](https://pkg.go.dev/github.com/hellocashmere/teleflow)
[![Tests](https://github.com/hellocashmere/teleflow/actions/workflows/tests.yml/badge.svg)](https://github.com/hellocashmere/teleflow/actions/workflows/tests.yml)
[![codecov](https://codecov.io/gh/hellocashmere/teleflow/branch/main/graph/badge.svg)](https://codecov.io/gh/hellocashmere/teleflow)
[![License](https://img.shields.io/github/license/hellocashmere/teleflow)](LICENSE)

- [Overview](#overview)
- [Installation](#installation)
- [Getting Started](#getting-started)
- [Context](#context)
- [Messages](#messages)
- [Single-message forms](#single-message-forms)
- [License](#license)

## Overview

Teleflow is a conversation-flow package for [Telebot](https://github.com/tucnak/telebot).
It defines ordered, versioned steps, persists session state through a small storage interface, and routes text, callbacks, media, and other Telebot events to active flows.
Session state includes typed data and bounded step history.

## Installation

```sh
go get github.com/hellocashmere/teleflow
```

## Getting Started

This bot asks for a name and replies with a greeting:

```go
package main

import (
	"context"
	"log"
	"os"
	"time"

	"github.com/hellocashmere/teleflow"
	"github.com/hellocashmere/teleflow/storage"
	tele "gopkg.in/telebot.v4"
)

func main() {
	pref := tele.Settings{
		Token:  os.Getenv("TOKEN"),
		Poller: &tele.LongPoller{Timeout: 10 * time.Second},
	}

	bot, err := tele.NewBot(pref)
	if err != nil {
		log.Fatal(err)
	}

	bus := teleflow.NewBus(storage.NewMemory())

	bot.Handle(tele.OnText, bus.Handle)
	bot.Handle("/hello", GreetingHandler(context.Background(), bus))
	bot.Start()
}

func GreetingHandler(ctx context.Context, bus teleflow.Bus) tele.HandlerFunc {
	flow := bus.NewFlow(teleflow.FlowConfig{Name: "greeting", Version: 1})
	flow.Step("greeting", tele.OnText,
		func(c tele.Context, _ teleflow.Context) error {
			return c.Send("What's your name?")
		},
		func(c tele.Context, fc teleflow.Context) (teleflow.StepResult, error) {
			return fc.Next(), c.Send("Hello, " + c.Text() + "!")
		},
	)

	return func(c tele.Context) error {
		if err := flow.Build(); err != nil {
			return err
		}
		return bus.Start(ctx, c, flow)
	}
}
```

`bus.Handle` routes updates for active flows. Register it for each Telebot event used by the steps. `Start` creates a session or resumes its pending step-entry callback.

## Context

`Step` callbacks use `tele.Context` for the Telegram update and `teleflow.Context` for flow state. Both its begin and handle callbacks receive the flow context.
`StepContext` callbacks also receive the standard library `context.Context` for cancellation and deadlines; its begin callback does not receive the flow context.
`StepContextFlow` passes both contexts to its begin callback when the prompt needs saved flow data.

## Single-message forms

Set `UseFlowMessage` to make `c.Send` and `c.Reply` remember the sent message and make `c.Edit`, `c.EditCaption`, `c.EditOrSend`, and `c.EditOrReply` target it. When disabled, the original Telebot context is passed to callbacks. Set `DeleteMessages` to remove matching incoming messages before the handler runs. `DeleteInput` remains as a deprecated alias.

```go
flow := bus.NewFlow(teleflow.FlowConfig{
	Name:           "profile_link",
	Version:        1,
	UseFlowMessage: true,
	DeleteMessages: true,
})
```

Register a Back button callback with `bus.Back(ctx, c, "profile_link", "")`. It ignores callbacks for another flow or message. `BackMoved` means the previous step has been rendered; `BackAtStart` means the first-step session was canceled and the caller should render the parent menu. An empty step name accepts any current step. A flow name ending in `*` matches a prefix.

- `tele.Context` contains the current Telegram update and methods such as `Send`, `Edit`, `Text`, `Message`, and `Callback`.
- `teleflow.Context` contains the current flow state, typed data, transition methods, and operations on a bot message retained across updates.

Use `teleflow.Context` to pass data between steps:

```go
if err := fc.SetString("company", "Acme"); err != nil {
	return fc.Stay(), err
}

company, ok := fc.GetString("company")
```

Typed methods are available for strings, booleans, integers, floating-point numbers, durations, and times.
`Delete` removes a value, while `Has` checks whether a key exists.

The same context controls the next transition:

```go
return fc.Stay(), nil
return fc.Next(), nil
return fc.Back(), nil
return fc.Go("company_details"), nil
```

`Current` identifies the step whose handler is running, while `Step` reads the active step from the working session state.
`Depth` reports the retained history depth at the start of the callback, and `CanBack` reports whether that history contained a previous step.
A `teleflow.Context` belongs to one callback.
Its data changes are persisted only when the callback returns a valid transition without an error and the updated state is written successfully.

The standard library `context.Context` controls cancellation and deadlines for storage operations and context-aware callbacks.
It is accepted by `Bus.Start`, `Bus.HandleCtx`, and `Bus.Cancel`, and passed to storage methods.
Callbacks registered with `Flow.StepContext` receive it; callbacks registered with `Flow.Step` do not.
Use `Bus.HandleCtx(ctx)` instead of `Bus.Handle` when update handling must observe cancellation or deadlines:

```go
handler := bus.HandleCtx(ctx)

bot.Handle(tele.OnText, handler)
bot.Handle(tele.OnCallback, handler)
```

Use `Flow.StepContext` together with `Start(ctx, ...)` and `HandleCtx(ctx)` when step callbacks must observe cancellation:

```go
flow.StepContext(
	"company_details",
	tele.OnText,
	func(ctx context.Context, c tele.Context) error {
		return c.Send("Tell us about your company.")
	},
	func(
		ctx context.Context,
		c tele.Context,
		fc teleflow.Context,
	) (teleflow.StepResult, error) {
		if err := ctx.Err(); err != nil {
			return fc.Stay(), err
		}

		return fc.Next(), nil
	},
)
```

## Messages

The begin callback of `Step` can create or edit the flow message using Telebot message methods. Enable `UseFlowMessage` to track and edit one flow message:

```go
flow := bus.NewFlow(teleflow.FlowConfig{
	Name:           "link",
	Version:        1,
	UseFlowMessage: true,
})

flow.Step(
	"link",
	tele.OnText,
	func(c tele.Context, fc teleflow.Context) error {
		return c.EditOrSend("Send me a link.")
	},
	func(c tele.Context, fc teleflow.Context) (teleflow.StepResult, error) {
		link := c.Text()
		if err := c.Delete(); err != nil {
			return fc.Stay(), err
		}
		return fc.Next(), c.Edit("Saved: "+link)
	},
)
```

With `UseFlowMessage` enabled, `EditOrSend` edits the remembered message. On first use, it edits the callback's message or sends a new one and remembers its ID. `Edit` targets that remembered message even when `c` contains a later text update. When the remembered message contains a photo or other captioned media, editing it with a string changes its caption.

With `UseFlowMessage` enabled, `c.Send` and `c.Reply` make their new message the flow's remembered message. `c.SendAlbum` does not change that target, and `c.Delete` still deletes the current update's message. With the option disabled, Telebot methods keep their native behavior. `teleflow.Context` message operations remain available for existing code. Telegram edit failures are returned without sending a replacement message.

The message ID and caption flag are persisted with the session. A send that succeeds just before a storage failure can be repeated when the pending begin callback is retried.

## License

Teleflow is distributed under the [MIT License](LICENSE).
