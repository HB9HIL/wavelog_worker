// Package dxcluster connects to an upstream DX cluster API feed
// (github.com/int2001/dxclusterapi) and relays live spots to the "dxspots"
// topic, so browsers receive them over the same pub/sub as everything else.
//
// This is a deliberate exception to the Worker's "knows nothing" principle: here
// the Worker acts as a data source, not just a signal relay. The upstream feed is
// a single firehose of all spots; per-user enrichment (worked status) still
// happens in PHP, driven by the browser.
//
// The upstream speaks Socket.IO (Engine.IO v4) over WebSocket. We implement just
// the slice of that protocol we need — open, connect, ping/pong, and receiving
// "spot" events — instead of pulling in a full Socket.IO client dependency.
package dxcluster

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gorilla/websocket"
	"github.com/wavelog/wavelog_worker/internal/cluster"
	"github.com/wavelog/wavelog_worker/internal/registry"
)

// Topic is the pub/sub topic every relayed spot is published to.
const Topic = "dxspots"

const (
	dialTimeout = 10 * time.Second
	minBackoff  = 1 * time.Second
	maxBackoff  = 30 * time.Second
	// readTimeout must exceed the server's Engine.IO pingInterval (25s) plus a
	// margin; if no frame (not even a ping) arrives within it, the link is dead.
	readTimeout = 60 * time.Second
	// leaderPoll is how often we re-check leadership while waiting to lead and
	// while holding the connection (so we drop it promptly on loss).
	leaderPoll = 2 * time.Second
)

// reRegisterFreq refreshes the registration well before it expires. It is a var
// (not const) because registry.DefaultTTL is a var.
var reRegisterFreq = registry.DefaultTTL / 2

// outboundPayload is the inner push payload delivered to browsers. The ws layer
// wraps it again as {type:"push", payload:<this>}.
type outboundPayload struct {
	Type string          `json:"type"`
	Spot json.RawMessage `json:"spot"`
}

// spotEventArg is the object carried by a Socket.IO "spot" event:
// 42["spot", {"type":"spot","data":{...the spot...}}]
type spotEventArg struct {
	Data json.RawMessage `json:"data"`
}

// Run maintains the upstream connection for the whole process lifetime. Only the
// elected leader holds the connection and registers the topic; followers wait and
// take over on failover. It blocks until ctx is cancelled. baseURL is the dxcache
// HTTP(S) base, e.g. https://dxc.hamdata.app/dxcache.
func Run(ctx context.Context, baseURL string, pub cluster.Publisher, reg registry.Registry, elector Elector) {
	wsURL, origin, err := socketIOURL(baseURL)
	if err != nil {
		log.Printf("dxcluster: invalid dxcache_ws_url %q: %v — module not started", baseURL, err)
		return
	}
	log.Printf("dxcluster: relay configured for %s -> topic %q", wsURL, Topic)

	go elector.Run(ctx)
	// Keep the registration fresh while leading: topics expire after
	// registry.DefaultTTL. PHP also re-registers on every Bandmap page load, but
	// we must not depend on that happening within the TTL window.
	go reRegister(ctx, reg, elector)

	backoff := minBackoff
	for {
		if ctx.Err() != nil {
			return
		}
		if !elector.IsLeader() {
			// A different node holds the upstream link. Wait and re-check.
			if sleepCtx(ctx, leaderPoll) {
				return
			}
			backoff = minBackoff
			continue
		}

		// We are the leader: own the registration and the connection.
		reg.Register(Topic, registry.TopicMeta{RequireToken: true})
		leaderCtx, cancel := context.WithCancel(ctx)
		go watchLeadership(leaderCtx, cancel, elector)
		err := connectAndRelay(leaderCtx, wsURL, origin, pub)
		cancel()

		if ctx.Err() != nil {
			return
		}
		if leaderCtx.Err() != nil {
			// Stopped because we lost leadership, not a feed error — loop back to
			// the follower wait without backoff.
			backoff = minBackoff
			continue
		}
		log.Printf("dxcluster: connection lost (%v), reconnecting in %s", err, backoff)
		if sleepCtx(ctx, backoff) {
			return
		}
		if backoff *= 2; backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
}

// watchLeadership cancels leaderCtx as soon as this node stops leading, so the
// active connection is dropped promptly for the successor to take over.
func watchLeadership(leaderCtx context.Context, cancel context.CancelFunc, elector Elector) {
	ticker := time.NewTicker(leaderPoll)
	defer ticker.Stop()
	for {
		select {
		case <-leaderCtx.Done():
			return
		case <-ticker.C:
			if !elector.IsLeader() {
				log.Printf("dxcluster: lost leadership, releasing upstream connection")
				cancel()
				return
			}
		}
	}
}

// sleepCtx sleeps for d or until ctx is cancelled. It returns true if ctx was
// cancelled (the caller should stop).
func sleepCtx(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return true
	case <-time.After(d):
		return false
	}
}

// socketIOURL turns the dxcache base URL into the Socket.IO WebSocket endpoint
// and the matching Origin header value.
func socketIOURL(baseURL string) (wsURL, origin string, err error) {
	u, err := url.Parse(strings.TrimRight(baseURL, "/"))
	if err != nil {
		return "", "", err
	}
	origin = u.Scheme + "://" + u.Host
	switch u.Scheme {
	case "https":
		u.Scheme = "wss"
	case "http":
		u.Scheme = "ws"
	}
	u.Path = u.Path + "/socket.io/"
	u.RawQuery = "EIO=4&transport=websocket"
	return u.String(), origin, nil
}

// reRegister refreshes the topic registration periodically while this node leads.
func reRegister(ctx context.Context, reg registry.Registry, elector Elector) {
	ticker := time.NewTicker(reRegisterFreq)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if elector.IsLeader() {
				reg.Register(Topic, registry.TopicMeta{RequireToken: true})
			}
		}
	}
}

// connectAndRelay opens one upstream connection, performs the Socket.IO handshake
// and relays "spot" events until the connection fails or ctx is cancelled.
func connectAndRelay(ctx context.Context, wsURL, origin string, pub cluster.Publisher) error {
	dialCtx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	hdr := http.Header{}
	hdr.Set("Origin", origin)
	conn, _, err := websocket.DefaultDialer.DialContext(dialCtx, wsURL, hdr)
	if err != nil {
		return err
	}
	defer conn.Close()
	log.Printf("dxcluster: connected to %s", wsURL)

	// Close the connection when ctx is cancelled so ReadMessage unblocks.
	go func() {
		<-ctx.Done()
		conn.Close()
	}()

	for {
		conn.SetReadDeadline(time.Now().Add(readTimeout))
		_, data, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		frame := string(data)
		switch {
		case frame == "2": // Engine.IO PING -> reply PONG
			conn.WriteMessage(websocket.TextMessage, []byte("3"))
		case strings.HasPrefix(frame, "0{"): // Engine.IO OPEN -> Socket.IO CONNECT
			conn.WriteMessage(websocket.TextMessage, []byte("40"))
		case strings.HasPrefix(frame, "40"): // Socket.IO CONNECT ack
			log.Printf("dxcluster: upstream feed connected")
		case strings.HasPrefix(frame, "42"): // Socket.IO EVENT
			if payload := parseSpotEvent(frame); payload != nil {
				pub.Publish(Topic, payload)
			}
		}
	}
}

// parseSpotEvent extracts the spot from a Socket.IO event frame ("42[...]") and
// returns the ready-to-publish payload, or nil for non-spot / malformed events.
func parseSpotEvent(frame string) json.RawMessage {
	// Skip the "42" packet prefix (and any numeric ack id) up to the JSON array.
	i := strings.IndexByte(frame, '[')
	if i < 0 {
		return nil
	}
	var ev []json.RawMessage
	if err := json.Unmarshal([]byte(frame[i:]), &ev); err != nil || len(ev) < 2 {
		return nil
	}
	var name string
	if err := json.Unmarshal(ev[0], &name); err != nil || name != "spot" {
		return nil
	}
	var arg spotEventArg
	if err := json.Unmarshal(ev[1], &arg); err != nil || len(arg.Data) == 0 {
		return nil
	}
	payload, err := json.Marshal(outboundPayload{Type: "spot", Spot: arg.Data})
	if err != nil {
		return nil
	}
	return payload
}
