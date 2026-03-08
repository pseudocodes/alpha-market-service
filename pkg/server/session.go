package server

import (
	"encoding/json"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/yutiansut/alpha-market-service/pkg/logger"
	"github.com/yutiansut/alpha-market-service/pkg/model"
)

const (
	writeWait  = 10 * time.Second
	pongWait   = 60 * time.Second
	pingPeriod = (pongWait * 9) / 10
	maxMsgSize = 64 * 1024
)

// Session represents a WebSocket client session.
type Session struct {
	id     string
	conn   *websocket.Conn
	server *Server

	diff *DiffEngine

	// subscribed quotes: symbol → true
	quoteSubs map[string]bool
	// subscribed charts: chartID → ChartSubscription
	chartSubs map[string]*ChartSubscription

	sendCh chan []byte
	mu     sync.Mutex
	closed bool
}

type ChartSubscription struct {
	ChartID         string
	Symbol          string
	DurationSeconds int64
	ViewWidth       int
	NextID          int64 // next global positional ID for real-time pushes

	// Open bar tracking for real-time kline push
	OpenBarID  int64        // ID assigned to the current open bar (0 = none)
	OpenBar    *model.Kline // current in-progress bar state
	PrevCumVol int64        // previous cumulative volume for incremental calc
}

func NewSession(id string, conn *websocket.Conn, srv *Server) *Session {
	return &Session{
		id:        id,
		conn:      conn,
		server:    srv,
		diff:      NewDiffEngine(),
		quoteSubs: make(map[string]bool),
		chartSubs: make(map[string]*ChartSubscription),
		sendCh:    make(chan []byte, 256),
	}
}

func (s *Session) ID() string {
	return s.id
}

func (s *Session) Run() {
	go s.writePump()
	s.readPump()
}

func (s *Session) readPump() {
	defer func() {
		s.server.unregisterSession(s)
		s.conn.Close()
	}()

	s.conn.SetReadLimit(maxMsgSize)
	s.conn.SetReadDeadline(time.Now().Add(pongWait))
	s.conn.SetPongHandler(func(string) error {
		s.conn.SetReadDeadline(time.Now().Add(pongWait))
		return nil
	})

	for {
		_, message, err := s.conn.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseNormalClosure) {
				logger.L.Warnf("[session %s] read error: %v", s.id, err)
			}
			return
		}

		s.handleMessage(message)
	}
}

func (s *Session) writePump() {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		s.conn.Close()
	}()

	for {
		select {
		case message, ok := <-s.sendCh:
			s.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if !ok {
				s.conn.WriteMessage(websocket.CloseMessage, []byte{})
				return
			}
			if err := s.conn.WriteMessage(websocket.TextMessage, message); err != nil {
				return
			}
		case <-ticker.C:
			s.conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := s.conn.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

func (s *Session) handleMessage(raw []byte) {
	var msg map[string]interface{}
	if err := json.Unmarshal(raw, &msg); err != nil {
		logger.L.Warnf("[session %s] invalid JSON: %v", s.id, err)
		return
	}

	aid, _ := msg["aid"].(string)
	switch aid {
	case "subscribe_quote":
		s.server.handleSubscribeQuote(s, msg)
	case "set_chart":
		s.server.handleSetChart(s, msg)
	case "peek_message":
		// acknowledged; no-op for now
	default:
		logger.L.Debugf("[session %s] unknown aid: %s", s.id, aid)
	}
}

// Send sends a JSON message to the client.
func (s *Session) Send(data interface{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}

	b, err := json.Marshal(data)
	if err != nil {
		logger.L.Errorf("[session %s] marshal error: %v", s.id, err)
		return
	}

	select {
	case s.sendCh <- b:
	default:
		logger.L.Warnf("[session %s] send buffer full, dropping", s.id)
	}
}

// SendDiff computes diff and sends to client.
func (s *Session) SendDiff(diffs map[string]interface{}) {
	if len(diffs) == 0 {
		return
	}
	msg := BuildDiffMessage(diffs)
	s.Send(msg)
}

func (s *Session) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.closed = true
		close(s.sendCh)
	}
}

// AddQuoteSub tracks a quote subscription in this session.
func (s *Session) AddQuoteSub(symbol string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.quoteSubs[symbol] = true
}

// HasQuoteSub checks if this session subscribes to a symbol's quote.
func (s *Session) HasQuoteSub(symbol string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.quoteSubs[symbol]
}

// AddChartSub tracks a chart subscription.
func (s *Session) AddChartSub(sub *ChartSubscription) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.chartSubs[sub.ChartID] = sub
}

// RemoveChartSub removes a chart subscription.
func (s *Session) RemoveChartSub(chartID string) *ChartSubscription {
	s.mu.Lock()
	defer s.mu.Unlock()
	sub, ok := s.chartSubs[chartID]
	if ok {
		delete(s.chartSubs, chartID)
	}
	return sub
}

// GetChartSub returns a chart subscription by ID.
func (s *Session) GetChartSub(chartID string) *ChartSubscription {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.chartSubs[chartID]
}

// AllChartSubs returns all chart subscriptions for cleanup.
func (s *Session) AllChartSubs() []*ChartSubscription {
	s.mu.Lock()
	defer s.mu.Unlock()
	subs := make([]*ChartSubscription, 0, len(s.chartSubs))
	for _, sub := range s.chartSubs {
		subs = append(subs, sub)
	}
	return subs
}

// AllQuoteSubs returns all subscribed quote symbols.
func (s *Session) AllQuoteSubs() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	syms := make([]string, 0, len(s.quoteSubs))
	for sym := range s.quoteSubs {
		syms = append(syms, sym)
	}
	return syms
}
