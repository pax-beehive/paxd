package runtime

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type slotWriteProcess struct {
	*slotFakeLocalACPProcess
	writer    io.WriteCloser
	terminate func()
}

func (p *slotWriteProcess) Stdin() io.WriteCloser { return p.writer }

func (p *slotWriteProcess) Terminate(_ context.Context) error {
	p.terminate()
	return nil
}

func TestACPSlotSendWritesOneFrame(t *testing.T) {
	for _, payload := range []string{"{}", "{}\n"} {
		t.Run(payload, func(t *testing.T) {
			// Given a ready worker and a writer that records individual writes.
			var writes []string
			proc := &slotWriteProcess{writer: fakeWriteCloser{write: func(data []byte) (int, error) {
				writes = append(writes, string(data))
				return len(data), nil
			}}}
			slot := NewACPSlot(ACPSlotSpec{}, nil)
			slot.proc, slot.phase = proc, ACPSlotPhaseReady

			// When the slot sends a frame.
			err := slot.Send(t.Context(), []byte(payload))

			// Then the frame and its newline are written together.
			require.NoError(t, err)
			assert.Equal(t, []string{"{}\n"}, writes)
		})
	}
}

func TestACPSlotSendClassifiesWriteFailures(t *testing.T) {
	writeFailure := errors.New("worker stdin failed")
	for _, tc := range []struct {
		name      string
		written   int
		err       error
		wantCause error
		uncertain bool
		retired   bool
	}{
		{name: "no bytes written", err: writeFailure, wantCause: writeFailure},
		{name: "zero short write", wantCause: io.ErrShortWrite},
		{name: "partial write with error", written: 1, err: writeFailure, wantCause: writeFailure, uncertain: true, retired: true},
		{name: "partial short write", written: 2, wantCause: io.ErrShortWrite, uncertain: true, retired: true},
		{name: "complete frame with an error", written: 3, err: writeFailure, wantCause: writeFailure, uncertain: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Given a worker whose first frame write fails.
			writes := 0
			terminated := make(chan struct{})
			proc := &slotWriteProcess{
				writer: fakeWriteCloser{write: func(data []byte) (int, error) {
					writes++
					if writes == 1 {
						return tc.written, tc.err
					}
					return len(data), nil
				}},
				terminate: func() { close(terminated) },
			}
			slot := NewACPSlot(ACPSlotSpec{}, nil)
			slot.proc, slot.phase = proc, ACPSlotPhaseReady

			// When the slot sends a frame, then zero bytes remains retryable,
			// and a possible delivery retains both the uncertainty and its cause.
			err := slot.Send(t.Context(), []byte("{}"))
			require.ErrorIs(t, err, tc.wantCause)
			assert.Equal(t, tc.uncertain, errors.Is(err, errACPWriteUncertain))

			// A truncated frame seals the stream before any subsequent write.
			if tc.retired {
				assert.False(t, slot.Ready())
				require.Error(t, slot.Send(t.Context(), []byte("{}")))
				assert.Equal(t, 1, writes)
				select {
				case <-terminated:
				case <-time.After(eventuallyWait):
					t.Fatal("worker was not retired")
				}
				return
			}
			assert.True(t, slot.Ready())
			require.NoError(t, slot.Send(t.Context(), []byte("{}")))
			assert.Equal(t, 2, writes)
		})
	}
}

func TestACPSlotSendReturnsWhilePartialWriteRetirementWaits(t *testing.T) {
	// Given a worker that takes time to terminate after a partial write.
	terminating, allowExit := make(chan struct{}), make(chan struct{})
	defer close(allowExit)
	proc := &slotWriteProcess{
		writer: fakeWriteCloser{write: func([]byte) (int, error) { return 1, io.ErrShortWrite }},
		terminate: func() {
			close(terminating)
			<-allowExit
		},
	}
	slot := NewACPSlot(ACPSlotSpec{}, nil)
	slot.proc, slot.phase = proc, ACPSlotPhaseReady

	// When a frame is truncated, the send returns its error without waiting
	// for shutdown, and the worker accepts no more input during shutdown.
	result := make(chan error, 1)
	go func() { result <- slot.Send(t.Context(), []byte("{}")) }()
	select {
	case <-terminating:
	case <-time.After(eventuallyWait):
		t.Fatal("worker did not start terminating")
	}
	select {
	case err := <-result:
		require.ErrorIs(t, err, errACPWriteUncertain)
	case <-time.After(eventuallyWait):
		t.Fatal("send waited for worker termination")
	}
	require.ErrorContains(t, slot.Send(t.Context(), []byte("{}")), "not accepting input")
}

func TestACPSlotSendSerializesConcurrentFrames(t *testing.T) {
	// Given one frame already writing while another caller is ready to send.
	entered := make(chan string, 2)
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	proc := &slotWriteProcess{writer: fakeWriteCloser{write: func(data []byte) (int, error) {
		entered <- string(data)
		if string(data) == "{\"first\":true}\n" {
			<-release
		}
		return len(data), nil
	}}}
	slot := NewACPSlot(ACPSlotSpec{}, nil)
	slot.proc, slot.phase = proc, ACPSlotPhaseReady
	first, second := make(chan error, 1), make(chan error, 1)
	go func() { first <- slot.Send(t.Context(), []byte("{\"first\":true}\n")) }()
	select {
	case frame := <-entered:
		assert.Equal(t, "{\"first\":true}\n", frame)
	case <-time.After(eventuallyWait):
		t.Fatal("first frame never reached the writer")
	}
	secondStarted := make(chan struct{})
	go func() {
		close(secondStarted)
		second <- slot.Send(t.Context(), []byte("{\"second\":true}\n"))
	}()
	<-secondStarted

	// Then the second frame cannot enter the writer before the first exits.
	select {
	case frame := <-entered:
		t.Fatalf("concurrent write reached the worker: %q", frame)
	case <-time.After(25 * time.Millisecond):
	}
	unblock()
	require.NoError(t, <-first)
	require.NoError(t, <-second)
	assert.Equal(t, "{\"second\":true}\n", <-entered)
}
