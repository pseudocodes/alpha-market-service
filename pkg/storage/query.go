package storage

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/yutiansut/alpha-market-service/pkg/model"
)

// KlineQueryReq describes a kline history query.
type KlineQueryReq struct {
	Symbol          string
	DurationSeconds int64
	ViewWidth       int
	FocusDatetime   int64 // 0 = latest
	LeftKlineID     int64 // global position for pagination (1-based)
}

// QueryTicks returns the latest ticks for a symbol with ROW_NUMBER() as id.
func QueryTicks(ctx context.Context, db *sql.DB, symbol string, viewWidth int) ([]model.Tick, error) {
	q := `SELECT
	        ROW_NUMBER() OVER (ORDER BY datetime) AS id,
	        datetime, trading_day, last_price,
	        highest_price, lowest_price, tick_high, tick_low, average,
	        ask_price1, ask_volume1, bid_price1, bid_volume1,
	        ask_price2, ask_volume2, bid_price2, bid_volume2,
	        ask_price3, ask_volume3, bid_price3, bid_volume3,
	        ask_price4, ask_volume4, bid_price4, bid_volume4,
	        ask_price5, ask_volume5, bid_price5, bid_volume5,
	        volume, amount, open_interest
	      FROM ticks
	      WHERE symbol = ?
	      ORDER BY datetime
	      LIMIT ?`

	// TODO: for large datasets, optimize with subquery to get only tail
	rows, err := db.QueryContext(ctx, q, symbol, viewWidth)
	if err != nil {
		return nil, fmt.Errorf("query ticks: %w", err)
	}
	defer rows.Close()

	return scanTicks(rows)
}

func scanTicks(rows *sql.Rows) ([]model.Tick, error) {
	var result []model.Tick
	for rows.Next() {
		var t model.Tick
		err := rows.Scan(
			&t.ID, &t.Datetime, &t.TradingDay, &t.LastPrice,
			&t.HighestPrice, &t.LowestPrice, &t.TickHigh, &t.TickLow, &t.Average,
			&t.AskPrice1, &t.AskVolume1, &t.BidPrice1, &t.BidVolume1,
			&t.AskPrice2, &t.AskVolume2, &t.BidPrice2, &t.BidVolume2,
			&t.AskPrice3, &t.AskVolume3, &t.BidPrice3, &t.BidVolume3,
			&t.AskPrice4, &t.AskVolume4, &t.BidPrice4, &t.BidVolume4,
			&t.AskPrice5, &t.AskVolume5, &t.BidPrice5, &t.BidVolume5,
			&t.Volume, &t.Amount, &t.OpenInterest,
		)
		if err != nil {
			return nil, fmt.Errorf("scan tick: %w", err)
		}
		result = append(result, t)
	}
	return result, rows.Err()
}

// AggregateKlines queries and aggregates klines of arbitrary duration.
// It uses the three-layer storage strategy:
//   - duration < 60s or duration%60 != 0 → from ticks
//   - duration >= 60s and duration%60 == 0 and (duration < 900 or duration%900 != 0) → from klines_1m
//   - duration >= 900s and duration%900 == 0 → from klines_15m
//
// ID is computed as ROW_NUMBER() over the full dataset.
// LeftKlineID is used as OFFSET for pagination.
func AggregateKlines(ctx context.Context, db *sql.DB, req KlineQueryReq) ([]model.Kline, error) {
	durSec := req.DurationSeconds
	durNano := durSec * 1_000_000_000

	var sourceTable string
	var sourceDurNano int64

	switch {
	case durSec >= 900 && durSec%900 == 0:
		sourceTable = "klines_15m"
		sourceDurNano = 900_000_000_000
	case durSec >= 60 && durSec%60 == 0:
		sourceTable = "klines_1m"
		sourceDurNano = 60_000_000_000
	default:
		sourceTable = "ticks"
		sourceDurNano = 0
	}

	if sourceTable == "ticks" {
		return aggregateKlinesFromTicks(ctx, db, req, durNano)
	}
	return aggregateKlinesFromKlines(ctx, db, sourceTable, sourceDurNano, req, durNano)
}

func aggregateKlinesFromTicks(ctx context.Context, db *sql.DB, req KlineQueryReq, durNano int64) ([]model.Kline, error) {
	baseQ := fmt.Sprintf(`
		WITH all_bars AS (
			SELECT
				ROW_NUMBER() OVER (ORDER BY bar_dt) AS id,
				bar_dt AS datetime,
				open, high, low, close, volume, open_oi, close_oi
			FROM (
				SELECT
					CAST((datetime / %d) * %d AS BIGINT) AS bar_dt,
					FIRST(last_price ORDER BY datetime) AS open,
					MAX(tick_high)  AS high,
					MIN(tick_low)   AS low,
					LAST(last_price ORDER BY datetime)  AS close,
					FIRST(open_interest ORDER BY datetime) AS open_oi,
					LAST(open_interest ORDER BY datetime)  AS close_oi,
					MAX(volume) - MIN(volume) AS volume
				FROM ticks
				WHERE symbol = ?
				GROUP BY bar_dt
			)
		)
		SELECT id, datetime, open, high, low, close, volume, open_oi, close_oi
		FROM all_bars`, durNano, durNano)

	args := []interface{}{req.Symbol}

	if req.LeftKlineID > 0 {
		baseQ += " WHERE id >= ?"
		args = append(args, req.LeftKlineID)
	} else if req.FocusDatetime > 0 {
		baseQ += " WHERE id >= (SELECT COALESCE(MAX(id), 1) FROM all_bars WHERE datetime <= ?) - ?"
		args = append(args, req.FocusDatetime, req.ViewWidth/2)
	}

	baseQ += " ORDER BY id LIMIT ?"
	args = append(args, req.ViewWidth)

	return queryKlines(ctx, db, baseQ, args)
}

func aggregateKlinesFromKlines(ctx context.Context, db *sql.DB, sourceTable string, sourceDurNano int64, req KlineQueryReq, durNano int64) ([]model.Kline, error) {
	_ = sourceDurNano

	baseQ := fmt.Sprintf(`
		WITH all_bars AS (
			SELECT
				ROW_NUMBER() OVER (ORDER BY bar_dt) AS id,
				bar_dt AS datetime,
				open, high, low, close, volume, open_oi, close_oi
			FROM (
				SELECT
					CAST((datetime / %d) * %d AS BIGINT) AS bar_dt,
					FIRST(open ORDER BY datetime)  AS open,
					MAX(high)  AS high,
					MIN(low)   AS low,
					LAST(close ORDER BY datetime)  AS close,
					SUM(volume) AS volume,
					FIRST(open_oi ORDER BY datetime)  AS open_oi,
					LAST(close_oi ORDER BY datetime)  AS close_oi
				FROM %s
				WHERE symbol = ?
				GROUP BY bar_dt
			)
		)
		SELECT id, datetime, open, high, low, close, volume, open_oi, close_oi
		FROM all_bars`, durNano, durNano, sourceTable)

	args := []interface{}{req.Symbol}

	if req.LeftKlineID > 0 {
		baseQ += " WHERE id >= ?"
		args = append(args, req.LeftKlineID)
	} else if req.FocusDatetime > 0 {
		baseQ += " WHERE id >= (SELECT COALESCE(MAX(id), 1) FROM all_bars WHERE datetime <= ?) - ?"
		args = append(args, req.FocusDatetime, req.ViewWidth/2)
	}

	baseQ += " ORDER BY id LIMIT ?"
	args = append(args, req.ViewWidth)

	return queryKlines(ctx, db, baseQ, args)
}

func queryKlines(ctx context.Context, db *sql.DB, q string, args []interface{}) ([]model.Kline, error) {
	rows, err := db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("query klines: %w", err)
	}
	defer rows.Close()

	var result []model.Kline
	for rows.Next() {
		var k model.Kline
		if err := rows.Scan(&k.ID, &k.Datetime, &k.Open, &k.High, &k.Low, &k.Close, &k.Volume, &k.OpenOI, &k.CloseOI); err != nil {
			return nil, fmt.Errorf("scan kline: %w", err)
		}
		result = append(result, k)
	}
	return result, rows.Err()
}
