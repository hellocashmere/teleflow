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
