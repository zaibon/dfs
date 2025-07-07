package connpool

import (
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func startGRPCServer(t *testing.T) (string, func()) {
	lis, err := net.Listen("tcp", "localhost:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	go func() {
		err = server.Serve(lis)
		require.NoError(t, err)
	}()

	return lis.Addr().String(), server.Stop
}

func TestPool_GetAndClose(t *testing.T) {
	pool := NewPool(100 * time.Millisecond)
	t.Cleanup(pool.Close)

	addr, cleanup := startGRPCServer(t)
	t.Cleanup(cleanup)

	var calls int32
	dial := func(addr string) (*grpc.ClientConn, error) {
		atomic.AddInt32(&calls, 1)
		return grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}

	conn1, err := pool.Get(addr, dial)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	conn2, err := pool.Get(addr, dial)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	t.Logf("conn1: %p, conn2: %p", conn1, conn2)
	if conn1 != conn2 {
		t.Errorf("expected same connection for same address, got conn1: %p, conn2: %p", conn1, conn2)
	}

	if atomic.LoadInt32(&calls) != 1 {
		t.Errorf("expected dial to be called once, got %d", calls)
	}
}

func TestPool_Expiry(t *testing.T) {
	pool := NewPool(50 * time.Millisecond)
	defer pool.Close()

	addr, cleanup := startGRPCServer(t)
	t.Cleanup(cleanup)

	calls := int32(0)
	dial := func(addr string) (*grpc.ClientConn, error) {
		atomic.AddInt32(&calls, 1)
		return grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}

	_, err := pool.Get(addr, dial)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if atomic.LoadInt32(&calls) != 1 {
		t.Errorf("expected dial to be called once, got %d", calls)
	}

	time.Sleep(100 * time.Millisecond)
	_, err = pool.Get(addr, dial)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if atomic.LoadInt32(&calls) != 2 {
		t.Errorf("expected dial to be called twice after expiry, got %d", calls)
	}
}

func TestPool_ConcurrentGet(t *testing.T) {
	pool := NewPool(1 * time.Second)
	defer pool.Close()

	addr, cleanup := startGRPCServer(t)
	t.Cleanup(cleanup)

	calls := int32(0)
	dial := func(addr string) (*grpc.ClientConn, error) {
		time.Sleep(10 * time.Millisecond)
		atomic.AddInt32(&calls, 1)
		return grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := pool.Get(addr, dial)
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
		}()
	}
	wg.Wait()
	if atomic.LoadInt32(&calls) != 1 {
		t.Errorf("expected dial to be called once, got %d", calls)
	}
}

func TestPool_DialError(t *testing.T) {
	pool := NewPool(1 * time.Second)
	defer pool.Close()
	dial := func(addr string) (*grpc.ClientConn, error) {
		return nil, errors.New("fail")
	}
	_, err := pool.Get("fail", dial)
	if err == nil {
		t.Error("expected error from dial, got nil")
	}
}
