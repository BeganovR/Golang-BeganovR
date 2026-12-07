package grpctransport

import (
	"context"
	"net"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"

	tripv1 "github.com/BeganovR/Golang-BeganovR/internal/generated/trip/v1"
)

type WatchConnections struct {
	mu    sync.Mutex
	conns map[net.Addr]*watchConn
}

type watchListener struct {
	net.Listener
	conns *WatchConnections
}

type watchConn struct {
	net.Conn
	owner   *WatchConnections
	addr    net.Addr
	watched bool
	active  int
}

type watchConnKey struct{}

type otherRPCKey struct{}

type watchRPCKey struct{}

func (c *WatchConnections) Wrap(listener net.Listener) net.Listener {
	return watchListener{Listener: listener, conns: c}
}

func (l watchListener) Accept() (net.Conn, error) {
	raw, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	conn := &watchConn{Conn: raw, owner: l.conns, addr: raw.RemoteAddr()}
	l.conns.mu.Lock()
	if l.conns.conns == nil {
		l.conns.conns = make(map[net.Addr]*watchConn)
	}
	l.conns.conns[conn.addr] = conn
	l.conns.mu.Unlock()
	return conn, nil
}

func (c *watchConn) RemoteAddr() net.Addr { return c.addr }

func (c *watchConn) Close() error {
	c.owner.mu.Lock()
	delete(c.owner.conns, c.addr)
	c.owner.mu.Unlock()
	return c.Conn.Close()
}

func (c *WatchConnections) CloseIdle() {
	c.mu.Lock()
	var idle []*watchConn
	for _, conn := range c.conns {
		if conn.watched && conn.active == 0 {
			idle = append(idle, conn)
		}
	}
	c.mu.Unlock()
	for _, conn := range idle {
		_ = conn.Close()
	}
}

func (c *WatchConnections) TagConn(ctx context.Context, info *stats.ConnTagInfo) context.Context {
	c.mu.Lock()
	conn := c.conns[info.RemoteAddr]
	c.mu.Unlock()
	return context.WithValue(ctx, watchConnKey{}, conn)
}

func (c *WatchConnections) HandleConn(context.Context, stats.ConnStats) {}

func (c *WatchConnections) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	conn, _ := ctx.Value(watchConnKey{}).(*watchConn)
	if conn == nil {
		return ctx
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if info.FullMethodName == tripv1.TripService_WatchTripPositions_FullMethodName {
		conn.watched = true
		return context.WithValue(ctx, watchRPCKey{}, conn)
	}
	conn.active++
	return context.WithValue(ctx, otherRPCKey{}, conn)
}

func (c *WatchConnections) HandleRPC(ctx context.Context, event stats.RPCStats) {
	end, ok := event.(*stats.End)
	if !ok {
		return
	}
	if conn, ok := ctx.Value(watchRPCKey{}).(*watchConn); ok && status.Code(end.Error) == codes.ResourceExhausted {
		_ = conn.Close()
		return
	}
	conn, _ := ctx.Value(otherRPCKey{}).(*watchConn)
	if conn == nil {
		return
	}
	c.mu.Lock()
	conn.active--
	c.mu.Unlock()
}
