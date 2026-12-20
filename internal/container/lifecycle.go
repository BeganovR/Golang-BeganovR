package container

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"google.golang.org/grpc"
)

func (c *Container) Run(ctx context.Context) error {
	appCtx := context.WithoutCancel(ctx)
	drainCtx, stopDrain := context.WithCancel(appCtx)
	defer stopDrain()
	pollCtx, stopPolling := context.WithCancel(appCtx)
	defer stopPolling()
	c.positions.Start(appCtx)
	workerCtx, stopWorkers := context.WithCancel(appCtx)
	defer stopWorkers()
	purgerDone := make(chan struct{})
	go func() {
		defer close(purgerDone)
		c.purger.Run(workerCtx)
	}()
	var cacheDone chan struct{}
	if c.cache != nil {
		cacheDone = make(chan struct{})
		go func() { defer close(cacheDone); c.cache.Run(workerCtx) }()
	}
	brokerDone := c.runBroker(pollCtx, drainCtx)
	var eventsDone chan struct{}
	if c.events != nil {
		eventsDone = make(chan struct{})
		go func() {
			defer close(eventsDone)
			c.events.run(drainCtx)
		}()
	}
	serverErrs, servers := c.serve(appCtx)

	var err error
	select {
	case err = <-serverErrs:
		servers--
	case err = <-brokerDone:
		brokerDone = nil
	case <-ctx.Done():
		c.logger.Info("shutdown signal received")
	}

	shutdownCtx, cancel := context.WithTimeout(appCtx, c.shutdownTimeout)
	defer cancel()
	stopDrainTimer := context.AfterFunc(shutdownCtx, stopDrain)
	defer stopDrainTimer()
	stopPolling()
	grpcDone := c.stopGRPC(shutdownCtx)
	if shutdownErr := c.server.Shutdown(shutdownCtx); shutdownErr != nil {
		err = errors.Join(err, fmt.Errorf("shutdown HTTP: %w", shutdownErr), c.server.Close())
	}
	select {
	case grpcErr := <-grpcDone:
		err = errors.Join(err, grpcErr)
	case <-shutdownCtx.Done():
		err = errors.Join(err, shutdownCtx.Err())
	}
	stopWorkers()
	if cacheDone != nil {
		err = errors.Join(err, wait(shutdownCtx, cacheDone))
	}
	if c.events != nil {
		c.events.close()
	}
	err = errors.Join(err, c.positions.Shutdown(shutdownCtx), wait(shutdownCtx, purgerDone))
	if brokerDone != nil {
		select {
		case consumerErr := <-brokerDone:
			err = errors.Join(err, consumerErr)
		case <-shutdownCtx.Done():
			err = errors.Join(err, shutdownCtx.Err())
		}
	}
	if eventsDone != nil {
		err = errors.Join(err, wait(shutdownCtx, eventsDone))
	}
	for range servers {
		select {
		case serveErr := <-serverErrs:
			err = errors.Join(err, serveErr)
		case <-shutdownCtx.Done():
			err = errors.Join(err, shutdownCtx.Err())
		}
	}
	stopDrain()
	err = errors.Join(err, c.close(shutdownCtx))
	if err == nil {
		c.logger.Info("shutdown complete")
	}
	return err
}

func (c *Container) runBroker(ctx, drainCtx context.Context) <-chan error {
	if c.broker == nil {
		return nil
	}
	done := make(chan error, 1)
	go func() {
		err := c.broker.RunWithDrain(ctx, drainCtx)
		if err != nil {
			err = fmt.Errorf("run Kafka consumer: %w", err)
		} else if ctx.Err() == nil {
			err = errors.New("command consumer stopped unexpectedly")
		}
		done <- err
	}()
	return done
}

func (c *Container) serve(ctx context.Context) (<-chan error, int) {
	serverErrs := make(chan error, 2)
	go func() {
		c.logger.Info("HTTP server starting", "addr", c.server.Addr)
		err := c.server.ListenAndServe()
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		serverErrs <- err
	}()
	if c.grpcServer == nil {
		return serverErrs, 1
	}
	go func() {
		serverErrs <- c.serveGRPC(ctx)
	}()
	return serverErrs, 2
}

func (c *Container) serveGRPC(ctx context.Context) error {
	var config net.ListenConfig
	listener, err := config.Listen(ctx, "tcp", c.grpcAddr)
	if err != nil {
		return fmt.Errorf("listen gRPC: %w", err)
	}
	c.logger.Info("gRPC server starting", "addr", listener.Addr())
	if c.grpcWatchConns != nil {
		listener = c.grpcWatchConns.Wrap(listener)
	}
	if err := c.grpcServer.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
		return fmt.Errorf("serve gRPC: %w", err)
	}
	return nil
}

func (c *Container) stopGRPC(ctx context.Context) <-chan error {
	result := make(chan error, 1)
	if c.grpcServer == nil {
		result <- nil
		return result
	}
	c.watch.Close()
	c.grpcHealth.Shutdown()
	close(c.grpcControlDone)
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		c.grpcServer.GracefulStop()
	}()
	go func() {
		err := c.waitGRPC(ctx, stopped)
		if err != nil {
			c.grpcServer.Stop()
			<-stopped
		}
		result <- err
	}()
	return result
}

func (c *Container) waitGRPC(ctx context.Context, stopped <-chan struct{}) error {
	if c.grpcWatchConns == nil {
		return wait(ctx, stopped)
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return wait(ctx, stopped)
	}
	interval := max(time.Nanosecond, min(time.Until(deadline)/3, 250*time.Millisecond))
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-stopped:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			c.grpcWatchConns.CloseIdle()
		}
	}
}

func wait(ctx context.Context, done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
