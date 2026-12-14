package redis

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ErrNil indicates a Redis nil bulk string or nil array response.
var ErrNil = errors.New("redis: nil")

// Client is a lightweight, zero-dependency pooled RESP2 Redis client.
type Client struct {
	addr     string
	password string
	pool     chan net.Conn
	dialer   net.Dialer
	DialFunc func(ctx context.Context, addr string) (net.Conn, error)
	timeout  time.Duration
	mu       sync.Mutex
	closed   bool
}

// NewClient initializes a pooled Redis client. Call Ping to verify connectivity.
func NewClient(addr, password string, poolSize int) *Client {
	if poolSize <= 0 {
		poolSize = 16
	}
	return &Client{
		addr:     addr,
		password: password,
		pool:     make(chan net.Conn, poolSize),
		dialer:   net.Dialer{Timeout: 2 * time.Second},
		timeout:  2 * time.Second,
	}
}

// Close closes all pooled connections.
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	close(c.pool)
	c.mu.Unlock()

	for conn := range c.pool {
		_ = conn.Close()
	}
	return nil
}

func (c *Client) getConn(ctx context.Context) (net.Conn, error) {
	select {
	case conn, ok := <-c.pool:
		if ok && conn != nil {
			return conn, nil
		}
	default:
	}

	var conn net.Conn
	var err error
	if c.DialFunc != nil {
		conn, err = c.DialFunc(ctx, c.addr)
	} else {
		conn, err = c.dialer.DialContext(ctx, "tcp", c.addr)
	}
	if err != nil {
		return nil, err
	}
	if c.password != "" {
		if _, err := c.execOnConn(ctx, conn, "AUTH", c.password); err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("redis auth: %w", err)
		}
	}
	return conn, nil
}

func (c *Client) putConn(conn net.Conn, discard bool) {
	if discard {
		_ = conn.Close()
		return
	}
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		_ = conn.Close()
		return
	}
	select {
	case c.pool <- conn:
	default:
		_ = conn.Close()
	}
}

// Do executes an arbitrary Redis command and returns the parsed RESP2 value.
func (c *Client) Do(ctx context.Context, args ...any) (any, error) {
	conn, err := c.getConn(ctx)
	if err != nil {
		return nil, err
	}
	val, err := c.execOnConn(ctx, conn, args...)
	// Discard connection on network/protocol errors; keep on Redis logical ErrNil or server errors.
	var netErr net.Error
	discard := err != nil && (errors.Is(err, io.EOF) || errors.As(err, &netErr))
	c.putConn(conn, discard)
	return val, err
}

func (c *Client) execOnConn(ctx context.Context, conn net.Conn, args ...any) (any, error) {
	deadline := time.Now().Add(c.timeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = conn.SetDeadline(deadline)

	if err := writeCommand(conn, args...); err != nil {
		return nil, err
	}
	return readReply(bufio.NewReader(conn))
}

// Ping checks connectivity to Redis.
func (c *Client) Ping(ctx context.Context) error {
	_, err := c.Do(ctx, "PING")
	return err
}

// Get fetches a string value by key. Returns ErrNil if missing.
func (c *Client) Get(ctx context.Context, key string) ([]byte, error) {
	v, err := c.Do(ctx, "GET", key)
	if err != nil {
		return nil, err
	}
	b, ok := v.([]byte)
	if !ok {
		return nil, fmt.Errorf("redis: unexpected GET type %T", v)
	}
	return b, nil
}

// SetEx stores a byte slice with a TTL in seconds.
func (c *Client) SetEx(ctx context.Context, key string, val []byte, ttl time.Duration) error {
	ms := ttl.Milliseconds()
	if ms <= 0 {
		ms = 1000
	}
	_, err := c.Do(ctx, "SET", key, val, "PX", ms)
	return err
}

// Eval runs a Lua script with keys and args.
func (c *Client) Eval(ctx context.Context, script string, keys []string, args ...any) (any, error) {
	cmd := make([]any, 0, 3+len(keys)+len(args))
	cmd = append(cmd, "EVAL", script, len(keys))
	for _, k := range keys {
		cmd = append(cmd, k)
	}
	cmd = append(cmd, args...)
	return c.Do(ctx, cmd...)
}

func writeCommand(w io.Writer, args ...any) error {
	var sb strings.Builder
	fmt.Fprintf(&sb, "*%d\r\n", len(args))
	for _, arg := range args {
		var b []byte
		switch v := arg.(type) {
		case string:
			b = []byte(v)
		case []byte:
			b = v
		case int:
			b = []byte(strconv.Itoa(v))
		case int64:
			b = []byte(strconv.FormatInt(v, 10))
		case float64:
			b = []byte(strconv.FormatFloat(v, 'f', -1, 64))
		default:
			b = []byte(fmt.Sprint(v))
		}
		fmt.Fprintf(&sb, "$%d\r\n", len(b))
		sb.Write(b)
		sb.WriteString("\r\n")
	}
	_, err := io.WriteString(w, sb.String())
	return err
}

func readReply(r *bufio.Reader) (any, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	if len(line) < 3 {
		return nil, fmt.Errorf("redis: malformed reply %q", line)
	}
	prefix := line[0]
	payload := strings.TrimSuffix(line[1:], "\r\n")

	switch prefix {
	case '+':
		return payload, nil
	case '-':
		return nil, errors.New("redis: " + payload)
	case ':':
		n, err := strconv.ParseInt(payload, 10, 64)
		if err != nil {
			return nil, err
		}
		return n, nil
	case '$':
		n, err := strconv.Atoi(payload)
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, ErrNil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		return buf[:n], nil
	case '*':
		n, err := strconv.Atoi(payload)
		if err != nil {
			return nil, err
		}
		if n < 0 {
			return nil, ErrNil
		}
		arr := make([]any, n)
		for i := 0; i < n; i++ {
			v, err := readReply(r)
			if err != nil && !errors.Is(err, ErrNil) {
				return nil, err
			}
			arr[i] = v
		}
		return arr, nil
	default:
		return nil, fmt.Errorf("redis: unknown prefix %q", prefix)
	}
}
