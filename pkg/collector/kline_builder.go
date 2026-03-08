package collector

import (
	"github.com/yutiansut/alpha-market-service/pkg/model"
)

const (
	Dur1mNano  int64 = 60_000_000_000
	Dur15mNano int64 = 900_000_000_000
)

// KlineBuilder maintains 1min and 15min OpenBars for a single symbol.
type KlineBuilder struct {
	symbol string
	bar1m  *model.OpenBar
	bar15m *model.OpenBar
}

func NewKlineBuilder(symbol string) *KlineBuilder {
	return &KlineBuilder{symbol: symbol}
}

// OnTick processes a new tick and returns closed kline bars (if any).
func (kb *KlineBuilder) OnTick(tick *model.Tick) (closed1m *model.Kline, closed15m *model.Kline) {
	closed1m = kb.update1m(tick)
	if closed1m != nil {
		closed15m = kb.update15m(closed1m, tick.TradingDay)
	}
	return
}

func (kb *KlineBuilder) update1m(tick *model.Tick) *model.Kline {
	barDt := (tick.Datetime / Dur1mNano) * Dur1mNano

	if kb.bar1m == nil {
		kb.bar1m = kb.newOpenBar(Dur1mNano, barDt, tick)
		return nil
	}

	if kb.bar1m.BarDatetime == barDt {
		kb.updateOpenBar(kb.bar1m, tick)
		return nil
	}

	closed := kb.closeBar(kb.bar1m)

	// start new bar
	kb.bar1m = kb.newOpenBar(Dur1mNano, barDt, tick)
	return closed
}

func (kb *KlineBuilder) update15m(closed1m *model.Kline, tradingDay string) *model.Kline {
	barDt := (closed1m.Datetime / Dur15mNano) * Dur15mNano

	if kb.bar15m == nil {
		kb.bar15m = &model.OpenBar{
			Symbol:       kb.symbol,
			DurationNano: Dur15mNano,
			BarDatetime:  barDt,
			TradingDay:   tradingDay,
			Bar: model.Kline{
				Datetime: barDt,
				Open:     closed1m.Open,
				High:     closed1m.High,
				Low:      closed1m.Low,
				Close:    closed1m.Close,
				Volume:   closed1m.Volume,
				OpenOI:   closed1m.OpenOI,
				CloseOI:  closed1m.CloseOI,
			},
			Active: true,
		}
		return nil
	}

	if kb.bar15m.BarDatetime == barDt {
		// aggregate 1m bar into 15m bar
		b := &kb.bar15m.Bar
		if closed1m.High > b.High {
			b.High = closed1m.High
		}
		if closed1m.Low < b.Low {
			b.Low = closed1m.Low
		}
		b.Close = closed1m.Close
		b.Volume += closed1m.Volume
		b.CloseOI = closed1m.CloseOI
		return nil
	}

	closed := kb.bar15m.Bar

	// start new 15m bar from the 1m bar
	kb.bar15m = &model.OpenBar{
		Symbol:       kb.symbol,
		DurationNano: Dur15mNano,
		BarDatetime:  barDt,
		TradingDay:   tradingDay,
		Bar: model.Kline{
			Datetime: barDt,
			Open:     closed1m.Open,
			High:     closed1m.High,
			Low:      closed1m.Low,
			Close:    closed1m.Close,
			Volume:   closed1m.Volume,
			OpenOI:   closed1m.OpenOI,
			CloseOI:  closed1m.CloseOI,
		},
		Active: true,
	}
	return &closed
}

func (kb *KlineBuilder) newOpenBar(durNano, barDt int64, tick *model.Tick) *model.OpenBar {
	return &model.OpenBar{
		Symbol:       kb.symbol,
		DurationNano: durNano,
		BarDatetime:  barDt,
		TradingDay:   tick.TradingDay,
		Bar: model.Kline{
			Datetime: barDt,
			Open:     tick.LastPrice,
			High:     tick.TickHigh,
			Low:      tick.TickLow,
			Close:    tick.LastPrice,
			Volume:   0,
			OpenOI:   tick.OpenInterest,
			CloseOI:  tick.OpenInterest,
		},
		PrevCumVol: tick.Volume,
		Active:     true,
	}
}

func (kb *KlineBuilder) updateOpenBar(ob *model.OpenBar, tick *model.Tick) {
	b := &ob.Bar
	if tick.TickHigh > b.High {
		b.High = tick.TickHigh
	}
	if tick.TickLow < b.Low {
		b.Low = tick.TickLow
	}
	b.Close = tick.LastPrice
	b.CloseOI = tick.OpenInterest

	// incremental volume
	delta := tick.Volume - ob.PrevCumVol
	if delta > 0 {
		b.Volume += delta
	}
	ob.PrevCumVol = tick.Volume
}

func (kb *KlineBuilder) closeBar(ob *model.OpenBar) *model.Kline {
	return &model.Kline{
		Datetime: ob.Bar.Datetime,
		Open:     ob.Bar.Open,
		High:     ob.Bar.High,
		Low:      ob.Bar.Low,
		Close:    ob.Bar.Close,
		Volume:   ob.Bar.Volume,
		OpenOI:   ob.Bar.OpenOI,
		CloseOI:  ob.Bar.CloseOI,
	}
}

// Current1mBar returns the current unclosed 1m bar (for real-time push), or nil.
func (kb *KlineBuilder) Current1mBar() *model.OpenBar {
	return kb.bar1m
}

// Current15mBar returns the current unclosed 15m bar, or nil.
func (kb *KlineBuilder) Current15mBar() *model.OpenBar {
	return kb.bar15m
}
