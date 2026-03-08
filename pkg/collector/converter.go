package collector

import (
	"bytes"
	"fmt"
	"time"

	"github.com/pseudocodes/go2ctp/thost"
	"github.com/yutiansut/alpha-market-service/pkg/model"
)

func bytesToString(b []byte) string {
	n := bytes.IndexByte(b, 0)
	if n < 0 {
		n = len(b)
	}
	return string(b[:n])
}

// ctpTimeToNano converts CTP ActionDay + UpdateTime + UpdateMillisec to ns timestamp.
// For Tick/Kline internal use (storage, aggregation).
func ctpTimeToNano(actionDay, updateTime string, updateMillisec int32) int64 {
	t, err := time.ParseInLocation("20060102 15:04:05", actionDay+" "+updateTime, time.Local)
	if err != nil {
		return 0
	}
	return t.UnixNano() + int64(updateMillisec)*1_000_000
}

// formatQuoteDatetime builds the tqsdk-compatible datetime string:
//
//	"2026-03-07 02:29:59.500000"
//
// For DCE, ActionDay is unreliable and replaced with the current system date.
// UpdateMillisec (0-999) is expanded to microseconds.
func formatQuoteDatetime(exchangeID, actionDay, updateTime string, updateMillisec int32) string {
	day := actionDay
	if exchangeID == "DCE" {
		day = time.Now().Format("20060102")
	}

	// day="20260307", updateTime="02:29:59", updateMillisec=500
	// → "2026-03-07 02:29:59.500000"
	if len(day) == 8 {
		day = day[:4] + "-" + day[4:6] + "-" + day[6:8]
	}
	return fmt.Sprintf("%s %s.%06d", day, updateTime, int(updateMillisec)*1000)
}

// resolveSymbol maps a CTP instrument ID to the full "EXCHANGE.instrument" symbol
// using the registry. Falls back to the raw instrument ID if no mapping exists.
func resolveSymbol(md *thost.CThostFtdcDepthMarketDataField, registry *SymbolRegistry) string {
	inst := bytesToString(md.InstrumentID[:])
	if registry != nil {
		return registry.ResolveInstrument(inst)
	}
	return inst
}

func ConvertCTPToQuote(md *thost.CThostFtdcDepthMarketDataField, registry *SymbolRegistry) (symbol string, q model.Quote) {
	inst := bytesToString(md.InstrumentID[:])
	if registry != nil {
		symbol = registry.ResolveInstrument(inst)
	} else {
		symbol = inst
	}

	var exchangeID string
	if registry != nil {
		exchangeID = registry.ExchangeID(inst)
	}

	actionDay := bytesToString(md.ActionDay[:])
	updateTime := bytesToString(md.UpdateTime[:])
	tradingDay := bytesToString(md.TradingDay[:])

	q = model.Quote{
		InstrumentID:    symbol,
		Datetime:        formatQuoteDatetime(exchangeID, actionDay, updateTime, int32(md.UpdateMillisec)),
		LastPrice:       float64(md.LastPrice),
		OpenPrice:       float64(md.OpenPrice),
		HighestPrice:    float64(md.HighestPrice),
		LowestPrice:     float64(md.LowestPrice),
		ClosePrice:      float64(md.ClosePrice),
		Volume:          int64(md.Volume),
		Amount:          float64(md.Turnover),
		OpenInterest:    int64(md.OpenInterest),
		AskPrice1:       float64(md.AskPrice1),
		AskVolume1:      int64(md.AskVolume1),
		BidPrice1:       float64(md.BidPrice1),
		BidVolume1:      int64(md.BidVolume1),
		AskPrice2:       float64(md.AskPrice2),
		AskVolume2:      int64(md.AskVolume2),
		BidPrice2:       float64(md.BidPrice2),
		BidVolume2:      int64(md.BidVolume2),
		AskPrice3:       float64(md.AskPrice3),
		AskVolume3:      int64(md.AskVolume3),
		BidPrice3:       float64(md.BidPrice3),
		BidVolume3:      int64(md.BidVolume3),
		AskPrice4:       float64(md.AskPrice4),
		AskVolume4:      int64(md.AskVolume4),
		BidPrice4:       float64(md.BidPrice4),
		BidVolume4:      int64(md.BidVolume4),
		AskPrice5:       float64(md.AskPrice5),
		AskVolume5:      int64(md.AskVolume5),
		BidPrice5:       float64(md.BidPrice5),
		BidVolume5:      int64(md.BidVolume5),
		UpperLimitPrice: float64(md.UpperLimitPrice),
		LowerLimitPrice: float64(md.LowerLimitPrice),
		PreSettlement:   float64(md.PreSettlementPrice),
		PreClose:        float64(md.PreClosePrice),
		PreOpenInterest: float64(md.PreOpenInterest),
		AveragePrice:    float64(md.AveragePrice),
		TradingDay:      tradingDay,
		ActionDay:       actionDay,
	}
	return
}

func ConvertCTPToTick(md *thost.CThostFtdcDepthMarketDataField, registry *SymbolRegistry) (symbol string, t model.Tick) {
	inst := bytesToString(md.InstrumentID[:])
	if registry != nil {
		symbol = registry.ResolveInstrument(inst)
	} else {
		symbol = inst
	}

	var exchangeID string
	if registry != nil {
		exchangeID = registry.ExchangeID(inst)
	}

	actionDay := bytesToString(md.ActionDay[:])
	updateTime := bytesToString(md.UpdateTime[:])
	tradingDay := bytesToString(md.TradingDay[:])

	// For Tick storage, ActionDay also needs DCE fix before computing ns timestamp
	if exchangeID == "DCE" {
		actionDay = time.Now().Format("20060102")
	}

	t = model.Tick{
		Datetime:     ctpTimeToNano(actionDay, updateTime, int32(md.UpdateMillisec)),
		TradingDay:   tradingDay,
		LastPrice:    float64(md.LastPrice),
		HighestPrice: float64(md.HighestPrice),
		LowestPrice:  float64(md.LowestPrice),
		Average:      float64(md.AveragePrice),
		AskPrice1:    float64(md.AskPrice1), AskVolume1: int64(md.AskVolume1),
		BidPrice1:    float64(md.BidPrice1), BidVolume1: int64(md.BidVolume1),
		AskPrice2:    float64(md.AskPrice2), AskVolume2: int64(md.AskVolume2),
		BidPrice2:    float64(md.BidPrice2), BidVolume2: int64(md.BidVolume2),
		AskPrice3:    float64(md.AskPrice3), AskVolume3: int64(md.AskVolume3),
		BidPrice3:    float64(md.BidPrice3), BidVolume3: int64(md.BidVolume3),
		AskPrice4:    float64(md.AskPrice4), AskVolume4: int64(md.AskVolume4),
		BidPrice4:    float64(md.BidPrice4), BidVolume4: int64(md.BidVolume4),
		AskPrice5:    float64(md.AskPrice5), AskVolume5: int64(md.AskVolume5),
		BidPrice5:    float64(md.BidPrice5), BidVolume5: int64(md.BidVolume5),
		Volume:       int64(md.Volume),
		Amount:       float64(md.Turnover),
		OpenInterest: int64(md.OpenInterest),
	}
	return
}

// TickDeriver tracks per-symbol CTP cumulative extremes and derives
// per-tick TickHigh/TickLow for accurate Kline High/Low aggregation.
type TickDeriver struct {
	prevHighest map[string]float64
	prevLowest  map[string]float64
	prevTD      map[string]string
}

func NewTickDeriver() *TickDeriver {
	return &TickDeriver{
		prevHighest: make(map[string]float64),
		prevLowest:  make(map[string]float64),
		prevTD:      make(map[string]string),
	}
}

func (d *TickDeriver) Derive(symbol string, t *model.Tick) {
	if td, ok := d.prevTD[symbol]; ok && td != t.TradingDay {
		delete(d.prevHighest, symbol)
		delete(d.prevLowest, symbol)
	}
	d.prevTD[symbol] = t.TradingDay

	prevH, hasPrev := d.prevHighest[symbol]
	prevL := d.prevLowest[symbol]

	if !hasPrev {
		t.TickHigh = t.HighestPrice
		t.TickLow = t.LowestPrice
	} else {
		if t.HighestPrice > prevH {
			t.TickHigh = t.HighestPrice
		} else {
			t.TickHigh = t.LastPrice
		}
		if t.LowestPrice < prevL {
			t.TickLow = t.LowestPrice
		} else {
			t.TickLow = t.LastPrice
		}
	}

	d.prevHighest[symbol] = t.HighestPrice
	d.prevLowest[symbol] = t.LowestPrice
}
