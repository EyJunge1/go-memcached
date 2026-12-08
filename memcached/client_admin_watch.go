package memcached

import (
	"context"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

const _adminStreamLineLimit = 64 * 1024

// WatchTopic is a closed set of watch stream names. Other strings are rejected.
type WatchTopic string

// Watch topic constants are the accepted watch stream names.
const (
	// WatchFetchers is the fetchers watch topic.
	WatchFetchers WatchTopic = "fetchers"
	// WatchMutations is the mutations watch topic.
	WatchMutations WatchTopic = "mutations"
	// WatchEvictions is the evictions watch topic.
	WatchEvictions WatchTopic = "evictions"
	// WatchConnEvents is the connevents watch topic.
	WatchConnEvents WatchTopic = "connevents"
	// WatchProxyReqs is the proxyreqs watch topic.
	WatchProxyReqs WatchTopic = "proxyreqs"
	// WatchProxyEvents is the proxyevents watch topic.
	WatchProxyEvents WatchTopic = "proxyevents"
	// WatchProxyUser is the proxyuser watch topic.
	WatchProxyUser WatchTopic = "proxyuser"
	// WatchDeletions is the deletions watch topic.
	WatchDeletions WatchTopic = "deletions"
)

// WatchEvent is one watcher log line. Err is set when the stream ends in error.
type WatchEvent struct {
	// TS is the event timestamp when parsed.
	TS time.Time
	// GID is the server-assigned event id when present.
	GID uint64
	// Raw holds parsed key/value fields from the watcher line
	// (named Raw because watch lines are free-form; DumpEntry.Fields is the
	// URI-decoded metadump map on the dump path).
	Raw map[string]string
	// Err is set on the terminal error event when the stream fails.
	Err error
}

// DumpEntry is one metadump or mgdump line. Err is set when the stream ends in error.
type DumpEntry struct {
	// Fields holds URI-decoded metadump pairs when present
	// (DumpEntry.Fields vs WatchEvent.Raw: dumps are structured URI pairs;
	// watch lines stay free-form Raw maps).
	Fields map[string]string
	// Line is the raw mgdump line when present.
	Line string
	// Err is set on the terminal error entry when the stream fails.
	Err error
}

// WatchStream is a live watcher feed on a dedicated connection.
// Cancel the parent context or call Close to stop; Close waits for the reader
// goroutine to exit. Always call Close when finished.
// Client.Close also aborts the stream.
// One consumer should read Events; Close is safe from another goroutine.
type WatchStream struct {
	// Events receives watcher lines until the stream ends; it is closed when
	// the reader exits.
	Events <-chan WatchEvent

	cancel context.CancelFunc
	wg     sync.WaitGroup
	once   sync.Once
}

// Close cancels the stream and waits for the background reader to exit.
// It is safe to call more than once.
func (s *WatchStream) Close() {
	if s == nil {
		return
	}
	s.once.Do(func() {
		if s.cancel != nil {
			s.cancel()
		}
		s.wg.Wait()
	})
}

// sendAdminLine writes one admin command on a dedicated connection and maps the status reply.
func (a *AdminNode) sendAdminLine(
	ctx context.Context,
	cn wireConn,
	req *request,
	resp *response,
) error {
	c, err := a.boundClient()
	if err != nil {
		return err
	}
	c.enableUDPFraming(nil, req, resp)
	if err := req.send(ctx, cn, c.rt.writeTimeout); err != nil {
		return wrapTransport(fmt.Errorf("send: %w", err))
	}
	if err := resp.recv(ctx, cn, c.rt.readTimeout); err != nil {
		return wrapRecvError(fmt.Errorf("recv: %w", err))
	}
	return parseAdminReply(resp)
}

// acquireStream dials a dedicated socket for watch or dump; ctx must carry a deadline.
func (a *AdminNode) acquireStream(ctx context.Context) (wireConn, error) {
	if err := requireDeadline(ctx); err != nil {
		return nil, err
	}
	addr, c, err := a.resolveTarget()
	if err != nil {
		return nil, err
	}
	cn, err := c.dialDedicated(ctx, addr)
	if err != nil {
		return nil, wrapTransport(err)
	}
	return cn, nil
}

// Watch opens a watcher stream on the bound node.
// ctx must carry a deadline; cancel or expiry closes the dedicated connection.
// Call Close on the returned stream to wait for the reader goroutine.
func (a *AdminNode) Watch(ctx context.Context, topics ...WatchTopic) (*WatchStream, error) {
	if len(topics) == 0 {
		return nil, fmt.Errorf("watch: %w", ErrInvalidArgument)
	}
	for _, t := range topics {
		if !allowedWatchTopic(t) {
			return nil, fmt.Errorf("watch topic %q: %w", t, ErrInvalidArgument)
		}
	}
	start := time.Now()
	addr, c, err := a.resolveTarget()
	if err != nil {
		return nil, err
	}
	streamCtx, cancel := c.clientContext(ctx)
	cn, err := a.acquireStream(streamCtx)
	if err != nil {
		cancel()
		c.observeOp(ctx, start, OpWatch, addr, len(topics), err)
		return nil, err
	}

	req, resp := buildWatchCommand(topics)
	if err = a.sendAdminLine(streamCtx, cn, req, resp); err != nil {
		if cause := adminStreamContextErr(streamCtx, c); cause != nil {
			err = cause
		}
		cancel()
		releaseReqAndResp(req, resp)
		releaseDedicated(cn)
		c.observeOp(ctx, start, OpWatch, addr, len(topics), err)
		return nil, err
	}
	releaseReqAndResp(req, resp)

	// Size 1: brief consumer stall without unbounded buffering (Uber: 0 or 1).
	out := make(chan WatchEvent, 1)
	s := &WatchStream{Events: out, cancel: cancel}
	s.wg.Add(1)
	go func() {
		err := readWatch(streamCtx, c, cn, out)
		cancel()
		s.wg.Done()
		c.observeOp(ctx, start, OpWatch, addr, len(topics), err)
	}()
	return s, nil
}

// readWatch pumps watcher log lines into out until ctx ends or the stream fails.
func readWatch(ctx context.Context, c *Client, cn wireConn, out chan<- WatchEvent) error {
	defer close(out)
	defer releaseDedicated(cn)
	stop := context.AfterFunc(ctx, func() { _ = cn.Close() }) // best-effort: cancel closes stream
	defer stop()

	for {
		if err := adminStreamContextErr(ctx, c); err != nil {
			return err
		}
		_ = cn.setReadDeadline(time.Time{}) // best-effort: clear before ctx deadline
		if dl, ok := ctx.Deadline(); ok {
			_ = cn.setReadDeadline(dl) // best-effort: stream read bound
		}
		line, err := readAdminStreamLine(cn)
		if err != nil {
			if cause := adminStreamContextErr(ctx, c); cause != nil {
				return cause
			}
			err = wrapRecvError(err)
			select {
			case out <- WatchEvent{Err: err}:
			case <-ctx.Done():
			}
			return err
		}
		trimmed := trimCRLF(line)
		if err = adminStreamLineError(trimmed); err != nil {
			select {
			case out <- WatchEvent{Err: err}:
			case <-ctx.Done():
			}
			return err
		}
		ev := parseWatchEvent(string(trimmed))
		select {
		case out <- ev:
		case <-ctx.Done():
			return adminStreamContextErr(ctx, c)
		}
	}
}

func adminStreamContextErr(ctx context.Context, c *Client) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	// Close can interrupt the socket before cancellation propagates to ctx.
	if c.closed.Load() {
		return ErrClosed
	}
	return nil
}

// releaseDedicated closes an unpooled admin-stream socket.
func releaseDedicated(cn wireConn) {
	if cn == nil {
		return
	}
	_ = cn.Close()
}

// readAdminStreamLine reads one watcher or dump line, capped at _adminStreamLineLimit.
func readAdminStreamLine(cn wireConn) ([]byte, error) {
	var buf []byte
	var tmp [1]byte
	for {
		n, err := cn.Read(tmp[:])
		if n == 1 {
			buf = append(buf, tmp[0])
			if tmp[0] == '\n' {
				return buf, nil
			}
			if len(buf) > _adminStreamLineLimit {
				return nil, fmt.Errorf("admin line too long: %w", ErrMalformedResponse)
			}
		}
		if err != nil {
			if len(buf) > 0 && err == io.EOF {
				return buf, io.EOF
			}
			return buf, err
		}
	}
}

// parseWatchEvent decodes one URI-encoded watcher line into a WatchEvent.
func parseWatchEvent(line string) WatchEvent {
	raw := parseURIPairs(line)
	ev := WatchEvent{Raw: raw}
	if ts, ok := raw["ts"]; ok {
		ev.TS = parseWatchTS(ts)
	}
	if gid, ok := raw["gid"]; ok {
		ev.GID, _ = strconv.ParseUint(gid, 10, 64) // best-effort: invalid gid stays 0
	}
	return ev
}

// parseWatchTS parses a watcher ts field as seconds plus an optional microsecond integer.
func parseWatchTS(ts string) time.Time {
	secStr, frac, ok := strings.Cut(ts, ".")
	sec, err := strconv.ParseInt(secStr, 10, 64)
	if err != nil {
		return time.Time{}
	}
	var nsec int64
	if ok && frac != "" {
		usec, uerr := strconv.ParseInt(frac, 10, 64)
		// logger.c writes usec as an integer (0–999999), not a fractional
		// second. Values outside that range keep second precision only.
		if uerr == nil && usec >= 0 && usec <= 999999 {
			nsec = usec * 1000
		}
	}
	return time.Unix(sec, nsec)
}

// parseURIPairs splits a space-separated k=v line and URL-decodes each value.
func parseURIPairs(line string) map[string]string {
	out := make(map[string]string, strings.Count(line, " ")+1)
	for field := range strings.FieldsSeq(line) {
		k, v, ok := strings.Cut(field, "=")
		if !ok {
			continue
		}
		if dec, err := url.QueryUnescape(v); err == nil {
			v = dec
		}
		out[k] = v
	}
	return out
}
