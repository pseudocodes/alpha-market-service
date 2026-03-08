package collector

import (
	"context"
	"fmt"
	"os"
	"sync"

	"github.com/pseudocodes/go2ctp/ctp_dyn"
	"github.com/pseudocodes/go2ctp/thost"
	"github.com/yutiansut/alpha-market-service/config"
	"github.com/yutiansut/alpha-market-service/pkg/logger"
	"github.com/yutiansut/alpha-market-service/pkg/model"
	"github.com/yutiansut/alpha-market-service/pkg/storage"
)

// Collector is the data collection module (Module A).
// It connects to CTP, receives market data, persists ticks and klines to DuckDB,
// and pushes realtime events to the Server module via realtimeCh.
type Collector struct {
	cfg        *config.CollectorConfig
	registry   *SymbolRegistry
	store      *storage.DuckDBStore
	ringBufs   *storage.TickRingBufferManager
	writer     *storage.BatchWriter
	deriver    *TickDeriver
	builders   map[string]*KlineBuilder
	metas      map[string]*storage.SymbolMeta

	realtimeCh chan model.RealtimeEvent
	rawTickCh  chan *thost.CThostFtdcDepthMarketDataField

	mdApi       thost.MdApi
	spi         *mdSpi
	handler     CTPEventHandler
	tickCounter int64

	stopOnce   sync.Once
	stopCh     chan struct{}
	doneCh     chan struct{}
}

func New(cfg *config.CollectorConfig, store *storage.DuckDBStore, ringBufs *storage.TickRingBufferManager) *Collector {
	maxTier2 := 500 // will be overridden by server config if needed
	registry := NewSymbolRegistry(cfg.Symbols, maxTier2)

	c := &Collector{
		cfg:        cfg,
		registry:   registry,
		store:      store,
		ringBufs:   ringBufs,
		deriver:    NewTickDeriver(),
		builders:   make(map[string]*KlineBuilder),
		metas:      make(map[string]*storage.SymbolMeta),
		realtimeCh: make(chan model.RealtimeEvent, 4096),
		rawTickCh:  make(chan *thost.CThostFtdcDepthMarketDataField, 4096),
		stopCh:     make(chan struct{}),
		doneCh:     make(chan struct{}),
	}

	if cfg.Persistence.Enabled {
		c.writer = storage.NewBatchWriter(store, cfg.DuckDB.WriteBatchSize, cfg.DuckDB.WriteFlushMs)
	}

	return c
}

func (c *Collector) Registry() *SymbolRegistry {
	return c.registry
}

func (c *Collector) RealtimeCh() <-chan model.RealtimeEvent {
	return c.realtimeCh
}

func (c *Collector) PersistenceEnabled() bool {
	return c.cfg.Persistence.Enabled
}

// ConfiguredSymbols implements CollectorAPI.
func (c *Collector) ConfiguredSymbols() []string {
	return c.registry.ConfiguredSymbols()
}

// IsConfigured implements CollectorAPI.
func (c *Collector) IsConfigured(symbol string) bool {
	return c.registry.IsConfigured(symbol)
}

// AddQuoteOnlySub implements CollectorAPI.
func (c *Collector) AddQuoteOnlySub(symbol string) error {
	return c.registry.AddQuoteOnlySub(symbol)
}

// RemoveQuoteOnlySub implements CollectorAPI.
func (c *Collector) RemoveQuoteOnlySub(symbol string) bool {
	return c.registry.RemoveQuoteOnlySub(symbol)
}

func (c *Collector) Start(ctx context.Context) error {
	if c.cfg.Persistence.Enabled {
		metas, err := c.store.LoadAllMeta(ctx)
		if err != nil {
			return fmt.Errorf("load meta: %w", err)
		}
		c.metas = metas

		for symbol, meta := range c.metas {
			logger.L.Infof("meta loaded: %s td=%s, vol=%d",
				symbol, meta.LastTradingDay, meta.LastCumVolume)
			c.builders[symbol] = NewKlineBuilder(symbol)
		}

		c.writer.Start()
	}

	for _, symbol := range c.cfg.Symbols {
		if _, ok := c.builders[symbol]; !ok {
			c.builders[symbol] = NewKlineBuilder(symbol)
		}
		if _, ok := c.metas[symbol]; !ok {
			c.metas[symbol] = &storage.SymbolMeta{Symbol: symbol}
		}
	}

	// Wire Tier2 dynamic subscription callbacks
	c.registry.SetCallbacks(c.subscribeCTPSymbol, c.unsubscribeCTPSymbol)

	// Start pipeline goroutine
	go c.pipeline()

	// Start CTP connection
	if err := c.startCTP(); err != nil {
		return fmt.Errorf("start ctp: %w", err)
	}

	return nil
}

func (c *Collector) Stop() {
	c.stopOnce.Do(func() {
		close(c.stopCh)

		if c.mdApi != nil {
			c.mdApi.Release()
		}

		close(c.rawTickCh)
		<-c.doneCh // wait for pipeline to finish

		// Flush all meta before stopping the writer
		if c.writer != nil {
			for _, meta := range c.metas {
				metaCopy := *meta
				c.writer.WriteCh() <- storage.WriteItem{
					Type: storage.WriteItemMeta,
					Meta: &metaCopy,
				}
			}
			c.writer.Stop()
		}

		close(c.realtimeCh)
	})
}

// pipeline is the single-goroutine data processing loop.
func (c *Collector) pipeline() {
	defer close(c.doneCh)

	for md := range c.rawTickCh {
		c.processTick(md)
	}
}

func (c *Collector) processTick(md *thost.CThostFtdcDepthMarketDataField) {
	symbol, quote := ConvertCTPToQuote(md, c.registry)
	tier := c.registry.GetTier(symbol)

	if !c.cfg.Persistence.Enabled || tier == model.Tier2QuoteOnly {
		// Lightweight path: quote only
		c.realtimeCh <- &model.QuoteUpdateEvent{Sym: symbol, Data: quote, Tier: tier}
		return
	}

	// Full path: tick + kline persistence
	_, tick := ConvertCTPToTick(md, c.registry)
	c.deriver.Derive(symbol, &tick)

	meta := c.getMeta(symbol)
	meta.LastCumVolume = tick.Volume
	meta.LastTradingDay = tick.TradingDay

	if c.ringBufs != nil {
		c.ringBufs.GetOrCreate(symbol).Append(tick)
	}

	if c.writer != nil {
		c.writer.WriteCh() <- storage.WriteItem{
			Type:   storage.WriteItemTick,
			Symbol: symbol,
			Tick:   &tick,
		}
	}

	builder := c.getBuilder(symbol)
	closed1m, closed15m := builder.OnTick(&tick)

	if closed1m != nil {
		if c.writer != nil {
			kline := *closed1m
			c.writer.WriteCh() <- storage.WriteItem{
				Type:   storage.WriteItemKline,
				Symbol: symbol,
				Kline:  &kline,
				Table:  "klines_1m",
			}
		}
		c.realtimeCh <- &model.Kline1mCloseEvent{Sym: symbol, Bar: *closed1m}
	}

	if closed15m != nil {
		if c.writer != nil {
			kline := *closed15m
			c.writer.WriteCh() <- storage.WriteItem{
				Type:   storage.WriteItemKline,
				Symbol: symbol,
				Kline:  &kline,
				Table:  "klines_15m",
			}
		}
		c.realtimeCh <- &model.Kline15mCloseEvent{Sym: symbol, Bar: *closed15m}
	}

	// Periodically flush meta
	c.tickCounter++
	if c.tickCounter%100 == 0 && c.writer != nil {
		metaCopy := *meta
		c.writer.WriteCh() <- storage.WriteItem{
			Type: storage.WriteItemMeta,
			Meta: &metaCopy,
		}
	}

	c.realtimeCh <- &model.QuoteUpdateEvent{Sym: symbol, Data: quote, Tier: tier}
	c.realtimeCh <- &model.TickEvent{Sym: symbol, Data: tick}
}

func (c *Collector) getMeta(symbol string) *storage.SymbolMeta {
	m, ok := c.metas[symbol]
	if !ok {
		m = &storage.SymbolMeta{Symbol: symbol}
		c.metas[symbol] = m
	}
	return m
}

func (c *Collector) getBuilder(symbol string) *KlineBuilder {
	b, ok := c.builders[symbol]
	if !ok {
		b = NewKlineBuilder(symbol)
		c.builders[symbol] = b
	}
	return b
}

// startCTP initializes the CTP MdApi and connects.
// It does NOT auto-login or auto-subscribe; call Login() and Subscribe() explicitly.
func (c *Collector) startCTP() error {
	logger.L.Infof("CTP connecting to %s (broker=%s, user=%s)",
		c.cfg.CTP.FrontAddr, c.cfg.CTP.BrokerID, c.cfg.CTP.UserID)

	c.spi = newMdSpi(c, c.handler)

	if c.cfg.CTP.LibPath != "" {
		return c.startCTPDynamic()
	}
	return c.startCTPStatic()
}

func (c *Collector) startCTPDynamic() error {
	libPath := c.cfg.CTP.LibPath
	flowPath := c.cfg.CTP.FlowPath
	if flowPath == "" {
		flowPath = "./data/ctp_flow/"
	}
	if err := os.MkdirAll(flowPath, 0o755); err != nil {
		return fmt.Errorf("create ctp flow dir: %w", err)
	}

	logger.L.Infof("CTP dynamic mode: lib=%s, flow=%s", libPath, flowPath)

	mdApi := ctp_dyn.CreateMdApi(
		ctp_dyn.MdDynamicLibPath(libPath),
		ctp_dyn.MdFlowPath(flowPath),
		ctp_dyn.MdUsingUDP(false),
		ctp_dyn.MdMultiCast(false),
	)

	mdApi.RegisterSpi(c.spi)
	mdApi.RegisterFront(c.cfg.CTP.FrontAddr)
	mdApi.Init()

	c.mdApi = mdApi
	logger.L.Info("CTP MdApi initialized, waiting for OnFrontConnected callback")
	return nil
}

// SetEventHandler sets CTP lifecycle callbacks.
// Can be called before or after Start().
func (c *Collector) SetEventHandler(handler CTPEventHandler) {
	c.handler = handler
	if c.spi != nil {
		c.spi.mu.Lock()
		c.spi.handler = handler
		c.spi.mu.Unlock()
	}
}

// Login sends a CTP login request explicitly. Must be called after the
// OnConnected callback fires (or when the caller decides to log in).
func (c *Collector) Login() error {
	if c.mdApi == nil {
		return fmt.Errorf("ctp not connected")
	}
	cfg := c.cfg.CTP
	req := &thost.CThostFtdcReqUserLoginField{}
	copy(req.BrokerID[:], cfg.BrokerID)
	copy(req.UserID[:], cfg.UserID)
	copy(req.Password[:], cfg.Password)
	logger.L.Infof("sending CTP login request (broker=%s, user=%s)", cfg.BrokerID, cfg.UserID)
	c.mdApi.ReqUserLogin(req, 0)
	return nil
}

// Subscribe explicitly subscribes the given symbols to CTP market data.
// Symbols should be in "EXCHANGE.instrument" format; the exchange prefix
// is stripped before sending to CTP.
func (c *Collector) Subscribe(symbols ...string) error {
	if c.mdApi == nil {
		return fmt.Errorf("ctp not connected")
	}
	instruments := make([]string, 0, len(symbols))
	for _, sym := range symbols {
		instruments = append(instruments, c.registry.InstrumentID(sym))
	}
	if len(instruments) == 0 {
		return nil
	}
	logger.L.Infof("subscribing %d instruments: %v", len(instruments), instruments)
	c.mdApi.SubscribeMarketData(instruments...)
	return nil
}

// Unsubscribe explicitly unsubscribes the given symbols from CTP.
func (c *Collector) Unsubscribe(symbols ...string) error {
	if c.mdApi == nil {
		return nil
	}
	instruments := make([]string, 0, len(symbols))
	for _, sym := range symbols {
		instruments = append(instruments, c.registry.InstrumentID(sym))
	}
	if len(instruments) == 0 {
		return nil
	}
	logger.L.Infof("unsubscribing %d instruments: %v", len(instruments), instruments)
	c.mdApi.UnSubscribeMarketData(instruments...)
	return nil
}

// SubscribeConfigured subscribes all configured (Tier1) symbols.
// Convenience method typically called from OnLoginSuccess handler.
func (c *Collector) SubscribeConfigured() error {
	return c.Subscribe(c.cfg.Symbols...)
}

// subscribeCTPSymbol is the internal callback for Tier2 dynamic subscriptions.
func (c *Collector) subscribeCTPSymbol(symbol string) error {
	return c.Subscribe(symbol)
}

// unsubscribeCTPSymbol is the internal callback for Tier2 dynamic unsubscriptions.
func (c *Collector) unsubscribeCTPSymbol(symbol string) error {
	return c.Unsubscribe(symbol)
}
