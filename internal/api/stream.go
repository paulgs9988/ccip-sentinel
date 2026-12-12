package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/paulgs9988/ccip-sentinel/internal/core"
)

var streamTopics = []string{"chain", "provider", "sync", "reorg", "incident", "lane", "messages"}

type streamEvent struct {
	Name   string
	Topic  string
	Key    string
	Data   object
	Reason string
}

type pendingEvent struct {
	event streamEvent
	due   time.Time
}

type streamClient struct {
	topics map[string]struct{}
	events chan streamEvent
}

type streamHub struct {
	pool    *pgxpool.Pool
	clock   core.Clock
	config  Config
	metrics *metrics

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu          sync.Mutex
	clients     map[*streamClient]struct{}
	selectors   map[core.ChainID]string
	incoming    chan streamEvent
	listened    chan struct{}
	listenerPID atomic.Int64
	closed      bool
}

func newStreamHub(pool *pgxpool.Pool, clock core.Clock, config Config, metrics *metrics) *streamHub {
	ctx, cancel := context.WithCancel(context.Background())
	return &streamHub{pool: pool, clock: clock, config: config, metrics: metrics,
		ctx: ctx, cancel: cancel, clients: make(map[*streamClient]struct{}),
		selectors: make(map[core.ChainID]string), incoming: make(chan streamEvent, 512),
		listened: make(chan struct{}, 8)}
}

func (h *streamHub) start() {
	h.wg.Add(2)
	go h.listenLoop()
	go h.coalesceLoop()
}

func (h *streamHub) close() {
	h.cancel()
	h.wg.Wait()
	h.mu.Lock()
	if !h.closed {
		h.closed = true
		for client := range h.clients {
			close(client.events)
		}
		h.metrics.clients.Sub(float64(len(h.clients)))
		h.clients = make(map[*streamClient]struct{})
	}
	h.mu.Unlock()
}

func (h *streamHub) listenLoop() {
	defer h.wg.Done()
	everConnected := false
	for h.ctx.Err() == nil {
		if err := h.loadSelectors(h.ctx); err != nil {
			if h.clock.Sleep(h.ctx, h.config.StreamCoalesce) != nil {
				return
			}
			continue
		}
		connection, err := h.pool.Acquire(h.ctx)
		if err != nil {
			if h.clock.Sleep(h.ctx, h.config.StreamCoalesce) != nil {
				return
			}
			continue
		}
		if _, err = connection.Exec(h.ctx, `LISTEN sentinel_events`); err != nil {
			connection.Release()
			if h.clock.Sleep(h.ctx, h.config.StreamCoalesce) != nil {
				return
			}
			continue
		}
		var listenerPID int64
		if err = connection.QueryRow(h.ctx, `SELECT pg_backend_pid()`).Scan(&listenerPID); err != nil {
			connection.Release()
			if h.clock.Sleep(h.ctx, h.config.StreamCoalesce) != nil {
				return
			}
			continue
		}
		h.listenerPID.Store(listenerPID)
		select {
		case h.listened <- struct{}{}:
		default:
		}
		if everConnected {
			h.broadcast(streamEvent{Name: "resync", Data: object{}, Reason: "listener"})
		}
		everConnected = true
		for h.ctx.Err() == nil {
			notification, waitErr := connection.Conn().WaitForNotification(h.ctx)
			if waitErr != nil {
				break
			}
			var hint core.Hint
			if err := json.Unmarshal([]byte(notification.Payload), &hint); err != nil {
				continue
			}
			for _, event := range h.eventsForHint(h.ctx, hint) {
				select {
				case h.incoming <- event:
				case <-h.ctx.Done():
					connection.Release()
					return
				}
			}
		}
		h.listenerPID.Store(0)
		connection.Release()
	}
}

func (h *streamHub) loadSelectors(ctx context.Context) error {
	tx, err := h.pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return err
	}
	rows, err := tx.Query(ctx, `SELECT chain_id, selector::text FROM chains`)
	if err != nil {
		_ = tx.Rollback(context.WithoutCancel(ctx))
		return err
	}
	selectors := make(map[core.ChainID]string)
	for rows.Next() {
		var chain core.ChainID
		var selector string
		if err := rows.Scan(&chain, &selector); err != nil {
			rows.Close()
			_ = tx.Rollback(context.WithoutCancel(ctx))
			return err
		}
		selectors[chain] = selector
	}
	err = rows.Err()
	rows.Close()
	if err == nil {
		err = tx.Commit(ctx)
	} else {
		_ = tx.Rollback(context.WithoutCancel(ctx))
	}
	if err != nil {
		return err
	}
	h.mu.Lock()
	h.selectors = selectors
	h.mu.Unlock()
	return nil
}

func (h *streamHub) eventsForHint(ctx context.Context, hint core.Hint) []streamEvent {
	h.mu.Lock()
	selector := h.selectors[hint.ChainID]
	h.mu.Unlock()
	if selector == "" && hint.ChainID != 0 {
		if err := h.loadSelectors(ctx); err == nil {
			h.mu.Lock()
			selector = h.selectors[hint.ChainID]
			h.mu.Unlock()
		}
	}
	switch hint.Topic {
	case core.HintChain:
		if selector == "" {
			return nil
		}
		return []streamEvent{{Name: "chain.updated", Topic: "chain", Key: selector,
			Data: object{"chainSelector": selector}}}
	case core.HintProvider:
		if selector == "" {
			return nil
		}
		return []streamEvent{{Name: "provider.updated", Topic: "provider", Key: selector,
			Data: object{"chainSelector": selector}}}
	case core.HintSync:
		if selector == "" {
			return nil
		}
		return []streamEvent{{Name: "sync.updated", Topic: "sync", Key: selector,
			Data: object{"chainSelector": selector}}}
	case core.HintReorg:
		if selector == "" || hint.ID <= 0 {
			return nil
		}
		return []streamEvent{{Name: "reorg.detected", Topic: "reorg", Key: strconv.FormatInt(hint.ID, 10),
			Data: object{"reorgId": strconv.FormatInt(hint.ID, 10), "chainSelector": selector}}}
	case core.HintIncident:
		if hint.ID <= 0 {
			return nil
		}
		return []streamEvent{{Name: "incident.updated", Topic: "incident", Key: strconv.FormatInt(hint.ID, 10),
			Data: object{"incidentId": strconv.FormatInt(hint.ID, 10)}}}
	case core.HintLane:
		if selector == "" || hint.Remote == "" {
			return nil
		}
		lane := selector + "-" + hint.Remote
		if hint.Role == "offramp" {
			lane = hint.Remote + "-" + selector
		}
		return []streamEvent{{Name: "lane.updated", Topic: "lane", Key: lane,
			Data: object{"laneId": lane}}}
	case core.HintMessages:
		if hint.Source == "" || hint.Dest == "" || hint.Count <= 0 {
			return nil
		}
		lane := hint.Source + "-" + hint.Dest
		events := make([]streamEvent, 0, len(hint.IDs)+1)
		validIDs := 0
		for _, id := range hint.IDs {
			if _, err := parseHash(id); err != nil {
				continue
			}
			events = append(events, streamEvent{Name: "message.updated", Topic: "messages", Key: id,
				Data: object{"messageId": id, "laneId": lane}})
			validIDs++
		}
		if hint.Count > validIDs {
			events = append(events, streamEvent{Name: "messages.changed", Topic: "messages", Key: lane,
				Data: object{"laneId": lane, "count": hint.Count}})
		}
		return events
	default:
		return nil
	}
}

func (h *streamHub) coalesceLoop() {
	defer h.wg.Done()
	pending := make(map[string]pendingEvent)
	var timer core.Timer
	var timerChannel <-chan time.Time
	for {
		select {
		case <-h.ctx.Done():
			if timer != nil {
				timer.Stop()
			}
			return
		case event := <-h.incoming:
			key := event.Name + "\x00" + event.Key
			if existing, ok := pending[key]; ok {
				if event.Name == "messages.changed" {
					oldCount, _ := existing.event.Data["count"].(int)
					newCount, _ := event.Data["count"].(int)
					existing.event.Data["count"] = oldCount + newCount
					pending[key] = existing
				}
				continue
			}
			pending[key] = pendingEvent{event: event, due: h.clock.Now().Add(h.config.StreamCoalesce)}
			if timer == nil {
				timer = h.clock.NewTimer(h.config.StreamCoalesce)
				timerChannel = timer.C()
			}
		case <-timerChannel:
			now := h.clock.Now()
			for key, item := range pending {
				if !item.due.After(now) {
					h.broadcast(item.event)
					delete(pending, key)
				}
			}
			if len(pending) == 0 {
				timer = nil
				timerChannel = nil
				continue
			}
			var next time.Time
			for _, item := range pending {
				if next.IsZero() || item.due.Before(next) {
					next = item.due
				}
			}
			timer.Reset(next.Sub(now))
		}
	}
}

func (h *streamHub) subscribe(topics map[string]struct{}) (*streamClient, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed || len(h.clients) >= h.config.StreamMaxClients {
		return nil, false
	}
	client := &streamClient{topics: topics, events: make(chan streamEvent, streamClientBuffer)}
	h.clients[client] = struct{}{}
	h.metrics.clients.Inc()
	return client, true
}

func (h *streamHub) unsubscribe(client *streamClient) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.clients[client]; ok {
		delete(h.clients, client)
		h.metrics.clients.Dec()
	}
}

func (h *streamHub) broadcast(event streamEvent) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for client := range h.clients {
		if event.Name != "resync" {
			if _, ok := client.topics[event.Topic]; len(client.topics) != 0 && !ok {
				continue
			}
		}
		select {
		case client.events <- event:
		default:
			for len(client.events) > 0 {
				<-client.events
			}
			client.events <- streamEvent{Name: "resync", Data: object{}, Reason: "overflow"}
		}
	}
}

func (s *Server) serveStream(w http.ResponseWriter, r *http.Request) {
	requestID := prepareResponse(w)
	if err := rejectUnknownParameters(r, "topics"); err != nil {
		writeProblem(w, r, requestID, http.StatusBadRequest, err.Error())
		return
	}
	topics, err := parseTopics(r)
	if err != nil {
		writeProblem(w, r, requestID, http.StatusBadRequest, err.Error())
		return
	}
	client, ok := s.stream.subscribe(topics)
	if !ok {
		w.Header().Set("Retry-After", strconv.Itoa(s.config.StreamRetryAfter))
		writeProblem(w, r, requestID, http.StatusServiceUnavailable, "no event stream is free; retry later")
		return
	}
	defer s.stream.unsubscribe(client)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Connection", "keep-alive")
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeProblem(w, r, requestID, http.StatusInternalServerError, "the request could not be completed")
		return
	}
	if err := s.setStreamWriteDeadline(w); err != nil {
		return
	}
	w.WriteHeader(http.StatusOK)
	if err := s.writeStreamEvent(w, streamEvent{Name: "resync", Data: object{}, Reason: "connect"}); err != nil {
		return
	}
	flusher.Flush()
	heartbeat := s.clock.NewTimer(streamHeartbeat)
	defer heartbeat.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case event, open := <-client.events:
			if !open {
				return
			}
			if err := s.setStreamWriteDeadline(w); err != nil {
				return
			}
			if err := s.writeStreamEvent(w, event); err != nil {
				return
			}
			flusher.Flush()
		case <-heartbeat.C():
			if err := s.setStreamWriteDeadline(w); err != nil {
				return
			}
			if _, err := fmt.Fprint(w, ": heartbeat\n\n"); err != nil {
				return
			}
			flusher.Flush()
			heartbeat.Reset(streamHeartbeat)
		}
	}
}

func (s *Server) setStreamWriteDeadline(w http.ResponseWriter) error {
	err := http.NewResponseController(w).SetWriteDeadline(
		core.SystemClock{}.Now().Add(s.config.QueryTimeout),
	)
	if errors.Is(err, http.ErrNotSupported) {
		return nil
	}
	return err
}

func parseTopics(r *http.Request) (map[string]struct{}, error) {
	value, present, err := singleParameter(r, "topics")
	if err != nil {
		return nil, err
	}
	if !present {
		return nil, nil
	}
	result := make(map[string]struct{})
	for _, topic := range strings.Split(value, ",") {
		if !slices.Contains(streamTopics, topic) {
			return nil, fmt.Errorf("malformed topics")
		}
		result[topic] = struct{}{}
	}
	if len(result) == 0 {
		return nil, fmt.Errorf("malformed topics")
	}
	return result, nil
}

func (s *Server) writeStreamEvent(w http.ResponseWriter, event streamEvent) error {
	body, err := json.Marshal(event.Data)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event.Name, body); err != nil {
		return err
	}
	s.metrics.events.WithLabelValues(event.Name).Inc()
	if event.Name == "resync" {
		s.metrics.resyncs.WithLabelValues(event.Reason).Inc()
	}
	return nil
}
