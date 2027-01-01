package memcached

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

const _adminStreamLineLimit = _protocolLineLimit

var errWatchStopped = errors.New("watch stream closed by caller")

// WatchTopic is a closed set of watch stream names. Other strings are rejected.
type WatchTopic string

// Watch topic constants are the accepted watch stream names.
const (
	// WatchTopicFetchers is the fetchers watch topic.
	WatchTopicFetchers WatchTopic = "fetchers"
	// WatchTopicMutations is the mutations watch topic.
	WatchTopicMutations WatchTopic = "mutations"
	// WatchTopicEvictions is the evictions watch topic.
	WatchTopicEvictions WatchTopic = "evictions"
	// WatchTopicConnEvents is the connevents watch topic.
	WatchTopicConnEvents WatchTopic = "connevents"
	// WatchTopicProxyReqs is the proxyreqs watch topic.
	WatchTopicProxyReqs WatchTopic = "proxyreqs"
	// WatchTopicProxyEvents is the proxyevents watch topic.
	WatchTopicProxyEvents WatchTopic = "proxyevents"
	// WatchTopicProxyUser is the proxyuser watch topic.
	WatchTopicProxyUser WatchTopic = "proxyuser"
	// WatchTopicDeletions is the deletions watch topic.
	WatchTopicDeletions WatchTopic = "deletions"
)

// WatchEvent is one watcher log line. Err is set when the stream ends in error.
type WatchEvent struct {
	// TS is the event timestamp when parsed.
	TS time.Time
	// Err is set on the terminal error event when the stream fails.
	Err error
	// Raw holds parsed key/value fields from the watcher line
	// (named Raw because watch lines are free-form; DumpEntry.Fields is the
	// URI-decoded metadump map on the dump path).
	Raw map[string]string
	// GID is the server-assigned event id when present.
	GID uint64
}

// DumpEntry is one metadump or mgdump line. Err is set when the stream ends in error.
type DumpEntry struct {
	// Err is set on the terminal error entry when the stream fails.
	Err error
	// Fields holds URI-decoded metadump pairs when present
	// (DumpEntry.Fields vs WatchEvent.Raw: dumps are structured URI pairs;
	// watch lines stay free-form Raw maps).
	Fields map[string]string
	// Line is the raw mgdump line when present.
	Line string
}

// WatchStream is a live watcher feed on a dedicated connection.
// Cancel the parent context or call Close to stop; Close waits for the reader
// goroutine to exit. Always call Close when finished.
// Client.Close also aborts the stream. Check Err after Events closes.
// One consumer should read Events; Close is safe from another goroutine.
type WatchStream struct {
	terminalErr error
	// Events receives watcher lines until the stream ends; it is closed when
	// the reader exits.
	Events <-chan WatchEvent

	cancel context.CancelFunc
	done   chan struct{}
	wg     sync.WaitGroup
	once   sync.Once
}

// Err reports why the stream ended. It returns nil while the stream is active
// or if Close stopped it normally. Call it after draining Events or calling
// Close. Caller context cancellation and Client.Close are reported as errors.
func (s *WatchStream) Err() error {
	if s == nil {
		return nil
	}
	select {
	case <-s.done:
		return s.terminalErr
	default:
		return nil
	}
}

// Close cancels the stream and waits for the background reader to exit.
// It returns Err(), nil for a normal explicit stop. Repeated calls return the same result.
func (s *WatchStream) Close() error {
	if s == nil {
		return nil
	}
	s.once.Do(func() {
		if s.cancel != nil {
			s.cancel()
		}
		s.wg.Wait()
	})
	return s.Err()
}

func (c *Client) sendStreamCommand(ctx context.Context, cn wireConn, req *request) error {
	stop := context.AfterFunc(ctx, func() { _ = cn.Close() })
	defer stop()
	if err := cn.setWriteDeadline(operationDeadline(ctx, c.rt.writeTimeout)); err != nil {
		return fmt.Errorf("set write deadline: %w", err)
	}
	if err := req.sendReady(ctx, cn); err != nil {
		return err
	}
	if err := cn.setWriteDeadline(time.Time{}); err != nil {
		return fmt.Errorf("clear write deadline: %w", err)
	}
	return nil
}

// sendAdminLine writes one admin command on a dedicated connection and maps the status reply.
func (c *Client) sendAdminLine(
	ctx context.Context,
	cn wireConn,
	req *request,
	resp *response,
) error {
	c.enableUDPFraming(nil, req, resp)
	if err := c.sendStreamCommand(ctx, cn, req); err != nil {
		return wrapTransport(fmt.Errorf("send: %w", err))
	}
	stop := context.AfterFunc(ctx, func() { _ = cn.Close() })
	defer stop()
	if err := cn.setReadDeadline(operationDeadline(ctx, c.rt.readTimeout)); err != nil {
		return wrapRecvError(fmt.Errorf("set read deadline: %w", err))
	}
	// Keep buffered events after OK; readWatch clears the startup deadline.
	if err := resp.recvReady(ctx, cn); err != nil {
		return wrapRecvError(fmt.Errorf("recv: %w", err))
	}
	return parseAdminReply(resp)
}

// acquireStream dials a dedicated socket for watch or dump; ctx must carry a deadline.
func (c *Client) acquireStream(ctx context.Context, node *addr) (wireConn, error) {
	if err := requireDeadline(ctx); err != nil {
		return nil, err
	}
	cn, err := c.dialDedicated(ctx, node)
	if err != nil {
		return nil, wrapTransport(err)
	}
	return cn, nil
}

// Watch opens a watcher stream on the bound node.
// ctx must carry a deadline; cancel or expiry closes the dedicated connection.
// Call Close on the returned stream to wait for the reader goroutine.
func (a *AdminNode) Watch(ctx context.Context, topics ...WatchTopic) (*WatchStream, error) {
	start := time.Now()
	addr, c, err := a.targetPreflight(ctx)
	if err != nil {
		return nil, err
	}
	if len(topics) == 0 {
		return nil, fmt.Errorf("watch: %w", ErrInvalidArgument)
	}
	for _, t := range topics {
		if !allowedWatchTopic(t) {
			return nil, fmt.Errorf("watch topic %q: %w", t, ErrInvalidArgument)
		}
	}
	req, resp, err := buildWatchCommand(topics)
	if err != nil {
		return nil, err
	}
	defer releaseReqAndResp(req, resp)
	streamCtx, cancel := c.clientContext(ctx)
	cn, err := c.acquireStream(streamCtx, addr)
	if err != nil {
		cancel()
		c.observeOp(ctx, start, OpWatch, addr, len(topics), err)
		return nil, err
	}

	if err = c.sendAdminLine(streamCtx, cn, req, resp); err != nil {
		if cause := adminStreamContextErr(streamCtx, c); cause != nil {
			err = cause
		}
		cancel()
		releaseDedicated(cn)
		c.observeOp(ctx, start, OpWatch, addr, len(topics), err)
		return nil, err
	}

	// Size 1: brief consumer stall without unbounded buffering (Uber: 0 or 1).
	out := make(chan WatchEvent, 1)
	watchCtx, stopWatch := context.WithCancelCause(streamCtx)
	s := &WatchStream{
		Events: out,
		cancel: func() { stopWatch(errWatchStopped) },
		done:   make(chan struct{}),
	}
	s.wg.Add(1)
	go func() {
		err := readWatch(watchCtx, c, cn, out)
		if err == errWatchStopped {
			err = nil
		}
		s.terminalErr = err
		close(s.done)
		close(out)
		cancel()
		s.wg.Done()
		c.observeOp(ctx, start, OpWatch, addr, len(topics), err)
	}()
	return s, nil
}

// readWatch pumps watcher log lines into out until ctx ends or the stream fails.
func readWatch(ctx context.Context, c *Client, cn wireConn, out chan<- WatchEvent) error {
	defer releaseDedicated(cn)
	stop := context.AfterFunc(ctx, func() { _ = cn.Close() }) // best-effort: cancel closes stream
	defer stop()
	// Let the context enforce its deadline so a socket timeout cannot race
	// with publication of the context's cancellation cause.
	if err := cn.setReadDeadline(time.Time{}); err != nil {
		return watchReadError(ctx, c, out, fmt.Errorf("clear read deadline: %w", err))
	}

	for {
		if err := adminStreamContextErr(ctx, c); err != nil {
			return err
		}
		line, err := cn.readLine('\n')
		if err != nil {
			return watchReadError(ctx, c, out, err)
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

func watchReadError(ctx context.Context, c *Client, out chan<- WatchEvent, err error) error {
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

// parseWatchEvent decodes one URI-encoded watcher line into a WatchEvent.
func parseWatchEvent(line string) WatchEvent {
	raw := parseURIPairs(line)
	ev := WatchEvent{Raw: raw}
	if ts, ok := raw["ts"]; ok {
		ev.TS = parseWatchTS(ts)
	}
	if gid, ok := raw["gid"]; ok {
		if id, err := strconv.ParseUint(gid, _wireDecimalBase, _wireBitsUint64); err == nil {
			ev.GID = id
		}
	}
	return ev
}

// parseWatchTS parses a watcher ts field as seconds plus an optional microsecond integer.
func parseWatchTS(ts string) time.Time {
	secStr, frac, ok := strings.Cut(ts, ".")
	sec, err := strconv.ParseInt(secStr, _wireDecimalBase, _wireBitsInt64)
	if err != nil {
		return time.Time{}
	}
	var nsec int64
	if ok && frac != "" {
		usec, uerr := strconv.ParseInt(frac, _wireDecimalBase, _wireBitsInt64)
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
