package collector

import (
	"fmt"
	"sync"

	"github.com/yutiansut/alpha-market-service/pkg/model"
)

// SymbolRegistry manages Tier1 (configured) and Tier2 (dynamic quote-only) symbols,
// and maintains a bidirectional mapping between CTP instrument IDs and full symbols
// (e.g. "rb2510" <-> "SHFE.rb2510"), since CTP market data callbacks do not
// populate the ExchangeID field.
type SymbolRegistry struct {
	mu                sync.RWMutex
	configured        map[string]struct{} // Tier1: full symbol → exists
	quoteOnlyRefCount map[string]int      // Tier2: full symbol → ref count
	maxTier2          int

	instToSymbol   map[string]string // "rb2510" → "SHFE.rb2510"
	symbolToInst   map[string]string // "SHFE.rb2510" → "rb2510"
	instToExchange map[string]string // "rb2510" → "SHFE"

	onSubscribe   func(symbol string) error
	onUnsubscribe func(symbol string) error
}

func NewSymbolRegistry(configuredSymbols []string, maxTier2 int) *SymbolRegistry {
	cfg := make(map[string]struct{}, len(configuredSymbols))
	i2s := make(map[string]string, len(configuredSymbols))
	s2i := make(map[string]string, len(configuredSymbols))
	i2e := make(map[string]string, len(configuredSymbols))

	for _, s := range configuredSymbols {
		cfg[s] = struct{}{}
		exchange, inst := splitSymbol(s)
		i2s[inst] = s
		s2i[s] = inst
		if exchange != "" {
			i2e[inst] = exchange
		}
	}

	return &SymbolRegistry{
		configured:        cfg,
		quoteOnlyRefCount: make(map[string]int),
		maxTier2:          maxTier2,
		instToSymbol:      i2s,
		symbolToInst:      s2i,
		instToExchange:    i2e,
	}
}

func (r *SymbolRegistry) SetCallbacks(onSub, onUnsub func(string) error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.onSubscribe = onSub
	r.onUnsubscribe = onUnsub
}

// ResolveInstrument maps a CTP instrument ID (e.g. "rb2510") to the full
// symbol ("SHFE.rb2510"). Returns the instrument as-is if no mapping exists.
func (r *SymbolRegistry) ResolveInstrument(instrumentID string) string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if full, ok := r.instToSymbol[instrumentID]; ok {
		return full
	}
	return instrumentID
}

// InstrumentID returns the CTP instrument part of a full symbol.
func (r *SymbolRegistry) InstrumentID(symbol string) string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if inst, ok := r.symbolToInst[symbol]; ok {
		return inst
	}
	return stripExchangePrefix(symbol)
}

// ExchangeID returns the exchange for a CTP instrument ID (e.g. "rb2510" → "SHFE").
// Returns empty string if no mapping exists.
func (r *SymbolRegistry) ExchangeID(instrumentID string) string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.instToExchange[instrumentID]
}

func (r *SymbolRegistry) IsConfigured(symbol string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, ok := r.configured[symbol]
	return ok
}

func (r *SymbolRegistry) GetTier(symbol string) model.SymbolTier {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if _, ok := r.configured[symbol]; ok {
		return model.Tier1Configured
	}
	if _, ok := r.quoteOnlyRefCount[symbol]; ok {
		return model.Tier2QuoteOnly
	}
	return model.TierUnknown
}

func (r *SymbolRegistry) ConfiguredSymbols() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.configured))
	for s := range r.configured {
		out = append(out, s)
	}
	return out
}

func (r *SymbolRegistry) AddQuoteOnlySub(symbol string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if _, ok := r.configured[symbol]; ok {
		return nil
	}

	if cnt, ok := r.quoteOnlyRefCount[symbol]; ok {
		r.quoteOnlyRefCount[symbol] = cnt + 1
		return nil
	}

	if len(r.quoteOnlyRefCount) >= r.maxTier2 {
		return fmt.Errorf("tier2 symbol limit reached (%d)", r.maxTier2)
	}

	exchange, inst := splitSymbol(symbol)
	r.instToSymbol[inst] = symbol
	r.symbolToInst[symbol] = inst
	if exchange != "" {
		r.instToExchange[inst] = exchange
	}

	r.quoteOnlyRefCount[symbol] = 1

	if r.onSubscribe != nil {
		if err := r.onSubscribe(symbol); err != nil {
			delete(r.quoteOnlyRefCount, symbol)
			delete(r.instToSymbol, inst)
			delete(r.symbolToInst, symbol)
			delete(r.instToExchange, inst)
			return fmt.Errorf("ctp subscribe %s: %w", symbol, err)
		}
	}
	return nil
}

func (r *SymbolRegistry) RemoveQuoteOnlySub(symbol string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	cnt, ok := r.quoteOnlyRefCount[symbol]
	if !ok {
		return false
	}
	cnt--
	if cnt <= 0 {
		delete(r.quoteOnlyRefCount, symbol)

		_, inst := splitSymbol(symbol)
		delete(r.instToSymbol, inst)
		delete(r.symbolToInst, symbol)
		delete(r.instToExchange, inst)

		if r.onUnsubscribe != nil {
			r.onUnsubscribe(symbol)
		}
		return true
	}
	r.quoteOnlyRefCount[symbol] = cnt
	return false
}

// splitSymbol splits "SHFE.rb2510" into ("SHFE", "rb2510").
// Returns ("", symbol) if no dot is found.
func splitSymbol(symbol string) (exchange, instrument string) {
	for i, ch := range symbol {
		if ch == '.' {
			return symbol[:i], symbol[i+1:]
		}
	}
	return "", symbol
}

func stripExchangePrefix(symbol string) string {
	_, inst := splitSymbol(symbol)
	return inst
}
