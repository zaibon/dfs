package connpool

import (
	"sync"
	"time"

	"google.golang.org/grpc"
)

type closer interface {
	Close() error
}

type entry struct {
	conn     *grpc.ClientConn
	lastUsed time.Time
}

type Pool struct {
	mu     sync.Mutex
	conns  map[string]*entry
	expiry time.Duration
	stopCh chan struct{}
}

// NewPool creates a new connection pool with the given expiry duration
func NewPool(expiry time.Duration) *Pool {
	p := &Pool{
		conns:  make(map[string]*entry),
		expiry: expiry,
		stopCh: make(chan struct{}),
	}
	go p.cleanupLoop()
	return p
}

// Get returns a connection for the given address, creating one if needed
func (p *Pool) Get(addr string, dial func(string) (*grpc.ClientConn, error)) (*grpc.ClientConn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if e, ok := p.conns[addr]; ok {
		e.lastUsed = time.Now()
		return e.conn, nil
	}
	conn, err := dial(addr)
	if err != nil {
		return conn, err
	}
	p.conns[addr] = &entry{conn: conn, lastUsed: time.Now()}
	return conn, nil
}

// Close closes all connections in the pool and stops the cleanup goroutine
func (p *Pool) Close() {
	close(p.stopCh)
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, e := range p.conns {
		e.conn.Close()
	}
	p.conns = make(map[string]*entry)
}

// cleanupLoop periodically closes expired connections, stops on close(p.stopCh)
func (p *Pool) cleanupLoop() {
	ticker := time.NewTicker(p.expiry / 2)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			p.cleanup()
		case <-p.stopCh:
			return
		}
	}
}

func (p *Pool) cleanup() {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := time.Now()
	for addr, e := range p.conns {
		if now.Sub(e.lastUsed) > p.expiry {
			e.conn.Close()
			delete(p.conns, addr)
		}
	}
}
