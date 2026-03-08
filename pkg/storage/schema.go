package storage

import (
	"context"
	"database/sql"
	"fmt"
)

const schemaVersion = 2

const createTicksTable = `
CREATE TABLE IF NOT EXISTS ticks (
    symbol        VARCHAR NOT NULL,
    datetime      BIGINT  NOT NULL,
    trading_day   VARCHAR NOT NULL,
    last_price    DOUBLE  NOT NULL,
    highest_price DOUBLE  NOT NULL,
    lowest_price  DOUBLE  NOT NULL,
    tick_high     DOUBLE  NOT NULL,
    tick_low      DOUBLE  NOT NULL,
    average       DOUBLE  NOT NULL,
    ask_price1    DOUBLE, ask_volume1 INTEGER,
    bid_price1    DOUBLE, bid_volume1 INTEGER,
    ask_price2    DOUBLE, ask_volume2 INTEGER,
    bid_price2    DOUBLE, bid_volume2 INTEGER,
    ask_price3    DOUBLE, ask_volume3 INTEGER,
    bid_price3    DOUBLE, bid_volume3 INTEGER,
    ask_price4    DOUBLE, ask_volume4 INTEGER,
    bid_price4    DOUBLE, bid_volume4 INTEGER,
    ask_price5    DOUBLE, ask_volume5 INTEGER,
    bid_price5    DOUBLE, bid_volume5 INTEGER,
    volume        BIGINT  NOT NULL,
    amount        DOUBLE  NOT NULL,
    open_interest BIGINT  NOT NULL,
    PRIMARY KEY (symbol, datetime)
);
`

const createKlines1mTable = `
CREATE TABLE IF NOT EXISTS klines_1m (
    symbol      VARCHAR NOT NULL,
    datetime    BIGINT  NOT NULL,
    trading_day VARCHAR NOT NULL,
    open        DOUBLE  NOT NULL,
    high        DOUBLE  NOT NULL,
    low         DOUBLE  NOT NULL,
    close       DOUBLE  NOT NULL,
    volume      BIGINT  NOT NULL,
    open_oi     BIGINT  NOT NULL,
    close_oi    BIGINT  NOT NULL,
    PRIMARY KEY (symbol, datetime)
);
`

const createKlines15mTable = `
CREATE TABLE IF NOT EXISTS klines_15m (
    symbol      VARCHAR NOT NULL,
    datetime    BIGINT  NOT NULL,
    trading_day VARCHAR NOT NULL,
    open        DOUBLE  NOT NULL,
    high        DOUBLE  NOT NULL,
    low         DOUBLE  NOT NULL,
    close       DOUBLE  NOT NULL,
    volume      BIGINT  NOT NULL,
    open_oi     BIGINT  NOT NULL,
    close_oi    BIGINT  NOT NULL,
    PRIMARY KEY (symbol, datetime)
);
`

const createTickMetaTable = `
CREATE TABLE IF NOT EXISTS tick_meta (
    symbol           VARCHAR PRIMARY KEY,
    last_trading_day VARCHAR NOT NULL DEFAULT '',
    last_cum_volume  BIGINT  NOT NULL DEFAULT 0
);
`

var indexes = []string{
	"CREATE INDEX IF NOT EXISTS idx_ticks_td ON ticks(symbol, trading_day)",
	"CREATE INDEX IF NOT EXISTS idx_klines1m_td ON klines_1m(symbol, trading_day)",
	"CREATE INDEX IF NOT EXISTS idx_klines15m_td ON klines_15m(symbol, trading_day)",
}

func InitSchema(ctx context.Context, db *sql.DB) error {
	stmts := []string{
		createTicksTable,
		createKlines1mTable,
		createKlines15mTable,
		createTickMetaTable,
	}
	stmts = append(stmts, indexes...)

	for _, stmt := range stmts {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("exec schema stmt: %w\nSQL: %s", err, stmt)
		}
	}
	return nil
}

// CountRows returns the total row count for a symbol in a table.
func CountRows(ctx context.Context, db *sql.DB, table, symbol string) (int64, error) {
	var count int64
	err := db.QueryRowContext(ctx,
		fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE symbol = ?", table), symbol).Scan(&count)
	return count, err
}
