package model

type SymbolTier int

const (
	TierUnknown      SymbolTier = 0
	Tier1Configured  SymbolTier = 1 // full: quote + tick + kline
	Tier2QuoteOnly   SymbolTier = 2 // dynamic: quote only
)

type RealtimeEvent interface {
	EventType() string
	Symbol() string
}

type QuoteUpdateEvent struct {
	Sym  string
	Data Quote
	Tier SymbolTier
}

func (e *QuoteUpdateEvent) EventType() string { return "quote_update" }
func (e *QuoteUpdateEvent) Symbol() string    { return e.Sym }

type TickEvent struct {
	Sym  string
	Data Tick
}

func (e *TickEvent) EventType() string { return "tick" }
func (e *TickEvent) Symbol() string    { return e.Sym }

type Kline1mCloseEvent struct {
	Sym string
	Bar Kline
}

func (e *Kline1mCloseEvent) EventType() string { return "kline_1m_close" }
func (e *Kline1mCloseEvent) Symbol() string    { return e.Sym }

type Kline15mCloseEvent struct {
	Sym string
	Bar Kline
}

func (e *Kline15mCloseEvent) EventType() string { return "kline_15m_close" }
func (e *Kline15mCloseEvent) Symbol() string    { return e.Sym }

// CollectorAPI is the only contract between Server and Collector.
// V1: direct function calls. V2: replace with RPC stub.
type CollectorAPI interface {
	ConfiguredSymbols() []string
	IsConfigured(symbol string) bool
	AddQuoteOnlySub(symbol string) error
	RemoveQuoteOnlySub(symbol string) bool
	RealtimeCh() <-chan RealtimeEvent
	PersistenceEnabled() bool
}
