package container

import "context"

type positionWorker interface {
	Start(context.Context)
	Shutdown(context.Context) error
}

type commandConsumer interface {
	RunWithDrain(context.Context, context.Context) error
	Close()
}
