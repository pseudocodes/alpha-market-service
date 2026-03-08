package server

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/gorilla/websocket"
	"github.com/yutiansut/alpha-market-service/config"
	"github.com/yutiansut/alpha-market-service/pkg/logger"
	"github.com/yutiansut/alpha-market-service/pkg/model"
	"github.com/yutiansut/alpha-market-service/pkg/storage"
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  4096,
	WriteBufferSize: 4096,
	CheckOrigin:     func(r *http.Request) bool { return true },
}

// Server is the client-facing module (Module B).
// It manages WebSocket sessions, handles subscriptions, queries DuckDB, and pushes diffs.
type Server struct {
	cfg       *config.ServerConfig
	collector model.CollectorAPI
	store     *storage.DuckDBStore
	ringBufs  *storage.TickRingBufferManager

	// quote snapshot cache: symbol → latest Quote
	quoteCache sync.Map

	// sessions
	sessions   map[string]*Session
	sessionsMu sync.RWMutex
	nextSessID atomic.Int64

	stopCh chan struct{}
	doneCh chan struct{}
}

func NewServer(cfg *config.ServerConfig, coll model.CollectorAPI, store *storage.DuckDBStore, ringBufs *storage.TickRingBufferManager) *Server {
	return &Server{
		cfg:       cfg,
		collector: coll,
		store:     store,
		ringBufs:  ringBufs,
		sessions:  make(map[string]*Session),
		stopCh:    make(chan struct{}),
		doneCh:    make(chan struct{}),
	}
}

func (s *Server) Start(ctx context.Context) error {
	// Start event router goroutine
	go s.eventRouter()

	// Start HTTP/WebSocket server
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", s.handleWS)
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok"))
	})

	srv := &http.Server{
		Addr:    s.cfg.ListenAddr,
		Handler: mux,
	}

	go func() {
		<-s.stopCh
		srv.Shutdown(context.Background())
	}()

	logger.L.Infof("Server listening on %s", s.cfg.ListenAddr)
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.L.Errorf("Server listen error: %v", err)
		}
	}()

	return nil
}

func (s *Server) Stop() {
	close(s.stopCh)
}

func (s *Server) handleWS(w http.ResponseWriter, r *http.Request) {
	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		logger.L.Warnf("WebSocket upgrade error: %v", err)
		return
	}

	sessID := fmt.Sprintf("s%d", s.nextSessID.Add(1))
	sess := NewSession(sessID, conn, s)

	s.sessionsMu.Lock()
	s.sessions[sessID] = sess
	s.sessionsMu.Unlock()

	logger.L.Infof("new session: %s from %s", sessID, r.RemoteAddr)

	sess.Send(map[string]interface{}{
		"aid":        "rsp_login",
		"account_id": "",
		"session_id": sessID,
	})

	sess.Run()
}

func (s *Server) unregisterSession(sess *Session) {
	s.sessionsMu.Lock()
	delete(s.sessions, sess.id)
	s.sessionsMu.Unlock()

	// Cleanup Tier2 quote subscriptions
	for _, sym := range sess.AllQuoteSubs() {
		if !s.collector.IsConfigured(sym) {
			s.collector.RemoveQuoteOnlySub(sym)
		}
	}

	sess.Close()
	logger.L.Infof("session %s disconnected", sess.id)
}

// eventRouter reads realtime events from Collector and dispatches to sessions.
func (s *Server) eventRouter() {
	realtimeCh := s.collector.RealtimeCh()
	for {
		select {
		case evt, ok := <-realtimeCh:
			if !ok {
				return
			}
			s.dispatchEvent(evt)
		case <-s.stopCh:
			return
		}
	}
}

func (s *Server) dispatchEvent(evt model.RealtimeEvent) {
	switch e := evt.(type) {
	case *model.QuoteUpdateEvent:
		s.quoteCache.Store(e.Sym, e.Data)
		s.broadcastQuoteDiff(e.Sym, &e.Data)

	case *model.TickEvent:
		s.broadcastTickDiff(e.Sym, &e.Data)
		s.broadcastKlineFromTick(e.Sym, &e.Data)

	case *model.Kline1mCloseEvent:
		// only used for persistence (DuckDB write in collector); real-time
		// kline push is driven by tick-level open bar tracking above.

	case *model.Kline15mCloseEvent:
		// same as above
	}
}

func (s *Server) broadcastQuoteDiff(symbol string, q *model.Quote) {
	s.sessionsMu.RLock()
	defer s.sessionsMu.RUnlock()

	for _, sess := range s.sessions {
		if !sess.HasQuoteSub(symbol) {
			continue
		}
		path := "quotes/" + symbol
		diff, err := sess.diff.ComputeDiff(path, q)
		if err != nil || diff == nil {
			continue
		}
		sess.SendDiff(map[string]interface{}{
			"quotes": map[string]interface{}{
				symbol: diff,
			},
		})
	}
}

func (s *Server) broadcastTickDiff(symbol string, t *model.Tick) {
	s.sessionsMu.RLock()
	defer s.sessionsMu.RUnlock()

	for _, sess := range s.sessions {
		for _, sub := range sess.AllChartSubs() {
			if sub.Symbol != symbol {
				continue
			}
			if sub.DurationSeconds == 0 {
				s.pushChartTickUpdate(sess, sub, t)
			}
		}
	}
}

// broadcastKlineFromTick updates per-subscription open bars and pushes diffs.
// On each tick: update the open bar and push it (same ID).
// On bar transition: push the closed bar + a newborn skeletal bar, then
// apply the tick to the newborn and push the update.
func (s *Server) broadcastKlineFromTick(symbol string, tick *model.Tick) {
	s.sessionsMu.RLock()
	defer s.sessionsMu.RUnlock()

	for _, sess := range s.sessions {
		for _, sub := range sess.AllChartSubs() {
			if sub.Symbol != symbol || sub.DurationSeconds == 0 {
				continue
			}
			s.updateSubKlineBar(sess, sub, tick)
		}
	}
}

func (s *Server) updateSubKlineBar(sess *Session, sub *ChartSubscription, tick *model.Tick) {
	durNano := sub.DurationSeconds * 1_000_000_000
	barDt := (tick.Datetime / durNano) * durNano
	durNanoStr := fmt.Sprintf("%d", durNano)

	if sub.OpenBar == nil {
		// First tick after subscription — create the initial open bar
		sub.OpenBar = &model.Kline{
			Datetime: barDt,
			Open:     tick.LastPrice,
			High:     tick.LastPrice,
			Low:      tick.LastPrice,
			Close:    tick.LastPrice,
			Volume:   0,
			OpenOI:   tick.OpenInterest,
			CloseOI:  tick.OpenInterest,
		}
		sub.OpenBarID = sub.NextID
		sub.NextID++
		sub.PrevCumVol = tick.Volume

		s.pushKlineBar(sess, sub, sub.OpenBar, sub.OpenBarID, durNanoStr)
		return
	}

	if sub.OpenBar.Datetime != barDt {
		// ── Bar transition ──
		// 1. Finalize the closed bar (already up-to-date from previous ticks)
		closedBar := *sub.OpenBar
		closedID := sub.OpenBarID

		// 2. Create a newborn bar: OHLC = closed.Close, volume = 0
		newbornBar := model.Kline{
			Datetime: barDt,
			Open:     closedBar.Close,
			High:     closedBar.Close,
			Low:      closedBar.Close,
			Close:    closedBar.Close,
			Volume:   0,
			OpenOI:   closedBar.CloseOI,
			CloseOI:  closedBar.CloseOI,
		}
		newbornID := sub.NextID
		sub.NextID++

		// 3. Push closed bar + newborn bar together in one message
		sess.SendDiff(map[string]interface{}{
			"klines": map[string]interface{}{
				sub.Symbol: map[string]interface{}{
					durNanoStr: map[string]interface{}{
						"data": map[string]interface{}{
							fmt.Sprintf("%d", closedID):  &closedBar,
							fmt.Sprintf("%d", newbornID): &newbornBar,
						},
						"last_id": newbornID,
					},
				},
			},
		})

		// 4. Switch subscription state to the newborn bar
		sub.OpenBar = &newbornBar
		sub.OpenBarID = newbornID
		sub.PrevCumVol = tick.Volume

		// 5. Apply this tick to the newborn bar and push the update
		s.applyTickToBar(sub, tick)
		s.pushKlineBar(sess, sub, sub.OpenBar, sub.OpenBarID, durNanoStr)
		return
	}

	// ── Same bar: update with tick ──
	s.applyTickToBar(sub, tick)
	s.pushKlineBar(sess, sub, sub.OpenBar, sub.OpenBarID, durNanoStr)
}

func (s *Server) applyTickToBar(sub *ChartSubscription, tick *model.Tick) {
	b := sub.OpenBar
	if tick.TickHigh > b.High {
		b.High = tick.TickHigh
	}
	if tick.TickLow > 0 && tick.TickLow < b.Low {
		b.Low = tick.TickLow
	}
	b.Close = tick.LastPrice
	b.CloseOI = tick.OpenInterest

	delta := tick.Volume - sub.PrevCumVol
	if delta > 0 {
		b.Volume += delta
	}
	sub.PrevCumVol = tick.Volume
}

func (s *Server) pushKlineBar(sess *Session, sub *ChartSubscription, bar *model.Kline, id int64, durNanoStr string) {
	sess.SendDiff(map[string]interface{}{
		"klines": map[string]interface{}{
			sub.Symbol: map[string]interface{}{
				durNanoStr: map[string]interface{}{
					"data": map[string]interface{}{
						fmt.Sprintf("%d", id): bar,
					},
					"last_id": id,
				},
			},
		},
	})
}

func (s *Server) pushChartTickUpdate(sess *Session, sub *ChartSubscription, t *model.Tick) {
	id := sub.NextID
	sub.NextID++

	idStr := fmt.Sprintf("%d", id)

	sess.SendDiff(map[string]interface{}{
		"ticks": map[string]interface{}{
			sub.Symbol: map[string]interface{}{
				"data": map[string]interface{}{
					idStr: t,
				},
				"last_id": id,
			},
		},
	})
}

// --- Request Handlers ---

func (s *Server) handleSubscribeQuote(sess *Session, msg map[string]interface{}) {
	insList, _ := msg["ins_list"].(string)
	if insList == "" {
		return
	}

	symbols := strings.Split(insList, ",")
	for _, sym := range symbols {
		sym = strings.TrimSpace(sym)
		if sym == "" {
			continue
		}

		tier := model.TierUnknown
		if s.collector.IsConfigured(sym) {
			tier = model.Tier1Configured
		} else if s.cfg.Tier2.Enabled {
			if err := s.collector.AddQuoteOnlySub(sym); err != nil {
				logger.L.Warnf("tier2 subscribe %s failed: %v", sym, err)
				continue
			}
			tier = model.Tier2QuoteOnly
		} else {
			logger.L.Warnf("subscribe_quote rejected for unconfigured symbol %s", sym)
			continue
		}

		_ = tier
		sess.AddQuoteSub(sym)

		// Push current snapshot if available
		if cached, ok := s.quoteCache.Load(sym); ok {
			q := cached.(model.Quote)
			path := "quotes/" + sym
			diff, err := sess.diff.ComputeDiff(path, &q)
			if err == nil && diff != nil {
				sess.SendDiff(map[string]interface{}{
					"quotes": map[string]interface{}{
						sym: diff,
					},
				})
			}
		}
	}
}

func (s *Server) handleSetChart(sess *Session, msg map[string]interface{}) {
	chartID, _ := msg["chart_id"].(string)
	if chartID == "" {
		return
	}

	insList, _ := msg["ins_list"].(string)

	// Unsubscribe: chart_id non-empty, ins_list empty
	if insList == "" {
		old := sess.RemoveChartSub(chartID)
		if old != nil {
			// Push null diff to signal chart removal
			sess.SendDiff(map[string]interface{}{
				"charts": map[string]interface{}{
					chartID: nil,
				},
			})
			logger.L.Infof("[session %s] chart %s unsubscribed", sess.ID(), chartID)
		}
		return
	}

	// Check symbol tier
	symbol := strings.TrimSpace(insList)
	if !s.collector.IsConfigured(symbol) {
		// Tier2: reject set_chart
		logger.L.Warnf("[session %s] set_chart rejected: %s is not a configured symbol", sess.ID(), symbol)
		sess.SendDiff(map[string]interface{}{
			"charts": map[string]interface{}{
				chartID: map[string]interface{}{
					"state": "error",
					"error": fmt.Sprintf("symbol %s does not support chart subscription (quote-only)", symbol),
				},
			},
		})
		return
	}

	// duration from protocol is in nanoseconds; convert to seconds
	durNano, _ := msg["duration"].(float64)
	durSec := int64(durNano / 1e9)
	viewWidth, _ := msg["view_width"].(float64)
	if viewWidth == 0 {
		viewWidth = 200
	}
	if viewWidth > float64(s.cfg.MaxViewWidth) {
		viewWidth = float64(s.cfg.MaxViewWidth)
	}

	focusDt, _ := msg["focus_datetime"].(float64)
	leftID, _ := msg["left_kline_id"].(float64)

	isHistoryQuery := focusDt > 0 || leftID > 0

	if !s.collector.PersistenceEnabled() && !isHistoryQuery {
		logger.L.Warnf("[session %s] set_chart rejected: persistence disabled", sess.ID())
		sess.SendDiff(map[string]interface{}{
			"charts": map[string]interface{}{
				chartID: map[string]interface{}{
					"state": "error",
					"error": "persistence disabled, only historical queries allowed",
				},
			},
		})
		return
	}

	sub := &ChartSubscription{
		ChartID:         chartID,
		Symbol:          symbol,
		DurationSeconds: durSec,
		ViewWidth:       int(viewWidth),
	}

	// Remove old subscription for same chart_id if exists
	sess.RemoveChartSub(chartID)
	sess.AddChartSub(sub)

	// Load initial data from DuckDB
	go s.loadChartData(sess, sub, int64(focusDt), int64(leftID))
}

func (s *Server) loadChartData(sess *Session, sub *ChartSubscription, focusDt, leftID int64) {
	if s.store == nil {
		return
	}

	ctx := context.Background()
	db := s.store.DB()
	durNanoStr := fmt.Sprintf("%d", sub.DurationSeconds*1_000_000_000)

	if sub.DurationSeconds > 0 {
		req := storage.KlineQueryReq{
			Symbol:          sub.Symbol,
			DurationSeconds: sub.DurationSeconds,
			ViewWidth:       sub.ViewWidth,
			FocusDatetime:   focusDt,
			LeftKlineID:     leftID,
		}

		klines, err := storage.AggregateKlines(ctx, db, req)
		if err != nil {
			logger.L.Errorf("[session %s] kline query error: %v", sess.ID(), err)
			return
		}

		dataMap := make(map[string]interface{})
		var lastID int64
		var leftRetID, rightRetID int64
		for _, k := range klines {
			dataMap[fmt.Sprintf("%d", k.ID)] = &k
			if leftRetID == 0 || k.ID < leftRetID {
				leftRetID = k.ID
			}
			if k.ID > rightRetID {
				rightRetID = k.ID
			}
			if k.ID > lastID {
				lastID = k.ID
			}
		}

		sub.NextID = lastID + 1
		moreData := len(klines) >= sub.ViewWidth

		// Initialize open bar tracking from the last loaded kline so that
		// incoming ticks update it in-place instead of creating a duplicate.
		if n := len(klines); n > 0 {
			last := klines[n-1]
			sub.OpenBarID = last.ID
			sub.OpenBar = &model.Kline{
				Datetime: last.Datetime,
				Open:     last.Open,
				High:     last.High,
				Low:      last.Low,
				Close:    last.Close,
				Volume:   last.Volume,
				OpenOI:   last.OpenOI,
				CloseOI:  last.CloseOI,
			}
		}

		sess.SendDiff(map[string]interface{}{
			"klines": map[string]interface{}{
				sub.Symbol: map[string]interface{}{
					durNanoStr: map[string]interface{}{
						"data":    dataMap,
						"last_id": lastID,
					},
				},
			},
			"charts": map[string]interface{}{
				sub.ChartID: map[string]interface{}{
					"left_id":   leftRetID,
					"right_id":  rightRetID,
					"more_data": moreData,
					"ready":     true,
				},
			},
			"mdhis_more_data": false,
		})
	} else {
		ticks, err := storage.QueryTicks(ctx, db, sub.Symbol, sub.ViewWidth)
		if err != nil {
			logger.L.Errorf("[session %s] tick query error: %v", sess.ID(), err)
			return
		}

		dataMap := make(map[string]interface{})
		var lastID int64
		var leftRetID, rightRetID int64
		for _, t := range ticks {
			dataMap[fmt.Sprintf("%d", t.ID)] = &t
			if leftRetID == 0 || t.ID < leftRetID {
				leftRetID = t.ID
			}
			if t.ID > rightRetID {
				rightRetID = t.ID
			}
			if t.ID > lastID {
				lastID = t.ID
			}
		}

		sub.NextID = lastID + 1
		moreData := len(ticks) >= sub.ViewWidth

		sess.SendDiff(map[string]interface{}{
			"ticks": map[string]interface{}{
				sub.Symbol: map[string]interface{}{
					"data":    dataMap,
					"last_id": lastID,
				},
			},
			"charts": map[string]interface{}{
				sub.ChartID: map[string]interface{}{
					"left_id":   leftRetID,
					"right_id":  rightRetID,
					"more_data": moreData,
					"ready":     true,
				},
			},
			"mdhis_more_data": false,
		})
	}
}
