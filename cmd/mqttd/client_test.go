package main

import (
	"bufio"
	"net"
	"testing"
	"testing/synctest"
)

// TestClient_Drop checks that a client reading slower than its messages come gets limit of them queued at most, then
// how many were dropped, and that answers are never dropped, but wait to be written.
func TestClient_Drop(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		far, near := net.Pipe()
		c := newClient(near, 2)
		r := bufio.NewReader(far)

		c.queueMessage([]byte("m1\n"))
		synctest.Wait() // The writer holds m1, until it is read.
		for _, m := range []string{"m2\n", "m3\n", "m4\n", "m5\n"} {
			c.queueMessage([]byte(m))
		}
		answered := make(chan struct{})
		go func() {
			c.queueAnswer([]byte("ok\n"))
			close(answered)
		}()
		synctest.Wait()
		select {
		case <-answered:
			t.Fatal("queueAnswer returned before its answer was written")
		default:
		}
		for _, want := range []string{"m1\n", "m2\n", "m3\n", "ok\n", "drop 2\n"} {
			if got, err := r.ReadString('\n'); got != want || err != nil {
				t.Fatalf("got %q, %v, want %q", got, err, want)
			}
		}
		<-answered

		// Then the next message, after a new drop: the drop line comes first.
		c.queueMessage([]byte("m6\n"))
		synctest.Wait()
		for _, m := range []string{"m7\n", "m8\n", "m9\n"} {
			c.queueMessage([]byte(m))
		}
		synctest.Wait()
		for _, want := range []string{"m6\n", "m7\n", "m8\n", "drop 1\n"} {
			if got, err := r.ReadString('\n'); got != want || err != nil {
				t.Fatalf("got %q, %v, want %q", got, err, want)
			}
		}

		closed := make(chan struct{})
		go func() {
			c.close()
			close(closed)
		}()
		<-closed
		if _, err := r.ReadString('\n'); err == nil {
			t.Error("the connection is still open")
		}
	})
}
