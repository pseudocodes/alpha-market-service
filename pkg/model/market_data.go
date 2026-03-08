package model

type Quote struct {
	InstrumentID string  `json:"instrument_id"`
	Datetime     string  `json:"datetime"` // "2006-01-02 15:04:05.000000"
	LastPrice    float64 `json:"last_price"`
	OpenPrice    float64 `json:"open"`
	HighestPrice float64 `json:"highest"`
	LowestPrice  float64 `json:"lowest"`
	ClosePrice   float64 `json:"close"`
	Volume       int64   `json:"volume"`
	Amount       float64 `json:"amount"`
	OpenInterest int64   `json:"open_interest"`

	AskPrice1  float64 `json:"ask_price1"`
	AskVolume1 int64   `json:"ask_volume1"`
	BidPrice1  float64 `json:"bid_price1"`
	BidVolume1 int64   `json:"bid_volume1"`
	AskPrice2  float64 `json:"ask_price2"`
	AskVolume2 int64   `json:"ask_volume2"`
	BidPrice2  float64 `json:"bid_price2"`
	BidVolume2 int64   `json:"bid_volume2"`
	AskPrice3  float64 `json:"ask_price3"`
	AskVolume3 int64   `json:"ask_volume3"`
	BidPrice3  float64 `json:"bid_price3"`
	BidVolume3 int64   `json:"bid_volume3"`
	AskPrice4  float64 `json:"ask_price4"`
	AskVolume4 int64   `json:"ask_volume4"`
	BidPrice4  float64 `json:"bid_price4"`
	BidVolume4 int64   `json:"bid_volume4"`
	AskPrice5  float64 `json:"ask_price5"`
	AskVolume5 int64   `json:"ask_volume5"`
	BidPrice5  float64 `json:"bid_price5"`
	BidVolume5 int64   `json:"bid_volume5"`

	UpperLimitPrice float64 `json:"upper_limit"`
	LowerLimitPrice float64 `json:"lower_limit"`
	PreSettlement   float64 `json:"pre_settlement"`
	PreClose        float64 `json:"pre_close"`
	PreOpenInterest float64 `json:"pre_open_interest"`
	AveragePrice    float64 `json:"average"`

	TradingDay string `json:"-"`
	ActionDay  string `json:"-"`
}

type Tick struct {
	ID           int64   `json:"id"`
	Datetime     int64   `json:"datetime"` // ns timestamp
	TradingDay   string  `json:"trading_day"`
	LastPrice    float64 `json:"last_price"`
	HighestPrice float64 `json:"highest"` // CTP cumulative high (monotonic increasing)
	LowestPrice  float64 `json:"lowest"`  // CTP cumulative low (monotonic decreasing)
	TickHigh     float64 `json:"-"`       // derived per-slice extreme for kline High
	TickLow      float64 `json:"-"`       // derived per-slice extreme for kline Low
	Average      float64 `json:"average"`

	AskPrice1  float64 `json:"ask_price1"`
	AskVolume1 int64   `json:"ask_volume1"`
	BidPrice1  float64 `json:"bid_price1"`
	BidVolume1 int64   `json:"bid_volume1"`
	AskPrice2  float64 `json:"ask_price2"`
	AskVolume2 int64   `json:"ask_volume2"`
	BidPrice2  float64 `json:"bid_price2"`
	BidVolume2 int64   `json:"bid_volume2"`
	AskPrice3  float64 `json:"ask_price3"`
	AskVolume3 int64   `json:"ask_volume3"`
	BidPrice3  float64 `json:"bid_price3"`
	BidVolume3 int64   `json:"bid_volume3"`
	AskPrice4  float64 `json:"ask_price4"`
	AskVolume4 int64   `json:"ask_volume4"`
	BidPrice4  float64 `json:"bid_price4"`
	BidVolume4 int64   `json:"bid_volume4"`
	AskPrice5  float64 `json:"ask_price5"`
	AskVolume5 int64   `json:"ask_volume5"`
	BidPrice5  float64 `json:"bid_price5"`
	BidVolume5 int64   `json:"bid_volume5"`

	Volume       int64   `json:"volume"` // cumulative within trading day
	Amount       float64 `json:"amount"`
	OpenInterest int64   `json:"open_interest"`
}

type Kline struct {
	ID       int64   `json:"id"`
	Datetime int64   `json:"datetime"` // bar start ns timestamp
	Open     float64 `json:"open"`
	High     float64 `json:"high"`
	Low      float64 `json:"low"`
	Close    float64 `json:"close"`
	Volume   int64   `json:"volume"` // incremental (not cumulative)
	OpenOI   int64   `json:"open_oi"`
	CloseOI  int64   `json:"close_oi"`
}

type OpenBar struct {
	Symbol       string
	DurationNano int64
	BarDatetime  int64
	TradingDay   string
	Bar          Kline
	PrevCumVol   int64 // previous cumulative volume for incremental calc
	Active       bool
}
