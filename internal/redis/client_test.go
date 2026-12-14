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
	"testing"
	"time"
)

func newMockPipeDialer() func(ctx context.Context, addr string) (net.Conn, error) {
	var mu sync.Mutex
	store := make(map[string][]byte)

	return func(_ context.Context, _ string) (net.Conn, error) {
		clientConn, serverConn := net.Pipe()
		go func(c net.Conn) {
			defer c.Close()
			r := bufio.NewReader(c)
			for {
				args, err := readMockCommand(r)
				if err != nil {
					return
				}
				if len(args) == 0 {
					continue
				}
				switch strings.ToUpper(args[0]) {
				case "PING":
					_, _ = io.WriteString(c, "+PONG\r\n")
				case "SET":
					if len(args) >= 3 {
						mu.Lock()
						store[args[1]] = []byte(args[2])
						mu.Unlock()
						_, _ = io.WriteString(c, "+OK\r\n")
					}
				case "GET":
					mu.Lock()
					val, ok := store[args[1]]
					mu.Unlock()
					if !ok {
						_, _ = io.WriteString(c, "$-1\r\n")
					} else {
						_, _ = fmt.Fprintf(c, "$%d\r\n%s\r\n", len(val), val)
					}
				case "EVAL":
					_, _ = io.WriteString(c, "*3\r\n:1\r\n:99\r\n:0\r\n")
				default:
					_, _ = io.WriteString(c, "-ERR unknown command\r\n")
				}
			}
		}(serverConn)
		return clientConn, nil
	}
}

func readMockCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	if !strings.HasPrefix(line, "*") {
		return nil, errors.New("expected array")
	}
	n, err := strconv.Atoi(strings.TrimSpace(line[1:]))
	if err != nil {
		return nil, err
	}
	args := make([]string, n)
	for i := 0; i < n; i++ {
		szLine, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		sz, err := strconv.Atoi(strings.TrimSpace(szLine[1:]))
		if err != nil {
			return nil, err
		}
		buf := make([]byte, sz+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args[i] = string(buf[:sz])
	}
	return args, nil
}

func TestRedisClientRoundTrip(t *testing.T) {
	client := NewClient("in-memory-pipe", "", 4)
	client.DialFunc = newMockPipeDialer()
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	if err := client.Ping(ctx); err != nil {
		t.Fatalf("Ping failed: %v", err)
	}
	if err := client.SetEx(ctx, "k1", []byte("hello"), 5*time.Second); err != nil {
		t.Fatalf("SetEx failed: %v", err)
	}
	got, err := client.Get(ctx, "k1")
	if err != nil || string(got) != "hello" {
		t.Fatalf("Get = %q, err=%v", got, err)
	}
	if _, err := client.Get(ctx, "missing"); !errors.Is(err, ErrNil) {
		t.Fatalf("expected ErrNil for missing key, got %v", err)
	}
	res, err := client.Eval(ctx, "return {1,99,0}", []string{"rl:1"})
	if err != nil {
		t.Fatalf("Eval failed: %v", err)
	}
	arr, ok := res.([]any)
	if !ok || len(arr) != 3 || arr[0].(int64) != 1 || arr[1].(int64) != 99 {
		t.Fatalf("unexpected Eval result: %#v", res)
	}
}
