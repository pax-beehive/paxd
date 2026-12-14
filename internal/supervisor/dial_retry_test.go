package supervisor

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"

	runtimes "github.com/pax-beehive/paxd/internal/runtime"
	"github.com/stretchr/testify/require"
)

// Exercise the real session classifier and supervisor together. Only the
// network and backoff clock are simulated.
func TestRemoteReconnectsAfterRepeatedDialTimeouts(t *testing.T) {
	clock := newFakeClock()
	store := newFakeRemoteStore()
	store.setDesired([]runtimes.RemoteSpec{remoteSpec("remote_1", 1, 0)})
	factory := &recoveringRemoteFactory{timeouts: 2}
	sup := NewRemoteSupervisor(RemoteSupervisorOptions{
		Store: store, Factory: factory, Clock: clock,
	})
	factory.sink = sup
	defer sup.base.stopAllAndWait("test complete")

	require.NoError(t, sup.Reconcile(t.Context()))
	for attempt := 1; attempt <= 2; attempt++ {
		require.Eventually(t, func() bool {
			slots := sup.Snapshot().Slots
			return len(slots) == 1 && slots[0].Phase == PhaseBackoff &&
				store.latestStatus("remote_1").ReconnectAttempt == attempt
		}, 2*time.Second, time.Millisecond)
		require.Equal(t, "dial_timeout", store.latestStatus("remote_1").LastErrorCode)
		clock.fireAll()
	}
	require.Eventually(t, func() bool {
		return store.latestStatus("remote_1").Phase == string(runtimes.PhaseConnected)
	}, 2*time.Second, time.Millisecond)
}

type recoveringRemoteFactory struct {
	sink     runtimes.SessionEventSink
	timeouts int
}

func (f *recoveringRemoteFactory) NewRemoteControlSession(spec runtimes.RemoteSpec) runtimes.Session {
	return runtimes.NewRemoteControlSession(runtimes.RemoteControlSessionConfig{
		Spec: spec, Headers: f, Dialer: f, SessionEventSink: f.sink,
		Runner: runtimes.NodeControlRunnerFunc(func(ctx context.Context, _ runtimes.WebSocketConn, _ runtimes.RemoteSpec) runtimes.Exit {
			<-ctx.Done()
			return runtimes.CanceledExit(ctx.Err())
		}),
	})
}

func (*recoveringRemoteFactory) Headers(context.Context, string) (http.Header, error) {
	return http.Header{}, nil
}

func (f *recoveringRemoteFactory) Dial(context.Context, string, http.Header) (runtimes.WebSocketConn, *http.Response, error) {
	if f.timeouts > 0 {
		f.timeouts--
		return nil, nil, &net.OpError{Op: "dial", Net: "tcp", Err: context.DeadlineExceeded}
	}
	return idleRemoteConn{}, nil, nil
}

type idleRemoteConn struct{}

func (idleRemoteConn) Close() error                      { return nil }
func (idleRemoteConn) ReadMessage() (int, []byte, error) { return 0, nil, net.ErrClosed }
func (idleRemoteConn) WriteMessage(int, []byte) error    { return nil }
