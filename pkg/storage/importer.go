package storage

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/yutiansut/alpha-market-service/pkg/logger"
)

// Importer handles bulk data import into DuckDB.
type Importer struct {
	db *sql.DB
}

func NewImporter(store *DuckDBStore) *Importer {
	return &Importer{db: store.DB()}
}

// ImportCSV imports a CSV file into the specified table.
// The CSV columns must match the table schema (without symbol).
// symbol is prepended as a constant column.
func (imp *Importer) ImportCSV(ctx context.Context, table, csvPath, symbol string, hasHeader bool) (int64, error) {
	absPath, err := filepath.Abs(csvPath)
	if err != nil {
		return 0, fmt.Errorf("resolve path: %w", err)
	}

	headerOpt := "true"
	if !hasHeader {
		headerOpt = "false"
	}

	q := fmt.Sprintf(`
		INSERT OR IGNORE INTO %s
		SELECT '%s' AS symbol, *
		FROM read_csv('%s', header=%s, auto_detect=true)`,
		table, symbol, absPath, headerOpt)

	result, err := imp.db.ExecContext(ctx, q)
	if err != nil {
		return 0, fmt.Errorf("import csv: %w", err)
	}
	n, _ := result.RowsAffected()
	return n, nil
}

// ImportParquet imports a Parquet file into the specified table.
func (imp *Importer) ImportParquet(ctx context.Context, table, parquetPath, symbol string) (int64, error) {
	absPath, err := filepath.Abs(parquetPath)
	if err != nil {
		return 0, fmt.Errorf("resolve path: %w", err)
	}

	q := fmt.Sprintf(`
		INSERT OR IGNORE INTO %s
		SELECT '%s' AS symbol, *
		FROM read_parquet('%s')`,
		table, symbol, absPath)

	result, err := imp.db.ExecContext(ctx, q)
	if err != nil {
		return 0, fmt.Errorf("import parquet: %w", err)
	}
	n, _ := result.RowsAffected()
	return n, nil
}

// ImportRawSQL executes an arbitrary SQL statement for advanced imports.
func (imp *Importer) ImportRawSQL(ctx context.Context, sqlStmt string) (int64, error) {
	result, err := imp.db.ExecContext(ctx, sqlStmt)
	if err != nil {
		return 0, fmt.Errorf("exec sql: %w", err)
	}
	n, _ := result.RowsAffected()
	return n, nil
}

// RebuildMeta scans ticks table to rebuild tick_meta entries.
func (imp *Importer) RebuildMeta(ctx context.Context, symbols []string) error {
	for _, sym := range symbols {
		var lastTD sql.NullString
		var lastVol sql.NullInt64

		imp.db.QueryRowContext(ctx,
			"SELECT MAX(trading_day), MAX(volume) FROM ticks WHERE symbol = ?", sym).
			Scan(&lastTD, &lastVol)

		meta := &SymbolMeta{
			Symbol:         sym,
			LastTradingDay: nullStr(lastTD),
			LastCumVolume:  nullInt(lastVol),
		}

		store := &DuckDBStore{db: imp.db}
		if err := store.UpsertMeta(ctx, meta); err != nil {
			return fmt.Errorf("upsert meta for %s: %w", sym, err)
		}
		logger.L.Infof("rebuilt meta for %s: td=%s, vol=%d",
			sym, meta.LastTradingDay, meta.LastCumVolume)
	}
	return nil
}

// GenerateKlines1m aggregates ticks into 1-minute klines for the given symbol.
func (imp *Importer) GenerateKlines1m(ctx context.Context, symbol string) (int64, error) {
	q := fmt.Sprintf(`
		INSERT OR IGNORE INTO klines_1m (symbol, datetime, trading_day, open, high, low, close, volume, open_oi, close_oi)
		SELECT
			'%s',
			bar_dt,
			FIRST(trading_day ORDER BY datetime),
			FIRST(last_price ORDER BY datetime),
			MAX(tick_high),
			MIN(tick_low),
			LAST(last_price ORDER BY datetime),
			MAX(volume) - MIN(volume),
			FIRST(open_interest ORDER BY datetime),
			LAST(open_interest ORDER BY datetime)
		FROM (
			SELECT *, (datetime / 60000000000) * 60000000000 AS bar_dt
			FROM ticks WHERE symbol = '%s'
		)
		GROUP BY bar_dt
		ORDER BY bar_dt`,
		symbol, symbol)

	result, err := imp.db.ExecContext(ctx, q)
	if err != nil {
		return 0, fmt.Errorf("generate klines_1m: %w", err)
	}
	n, _ := result.RowsAffected()
	return n, nil
}

// GenerateKlines15m aggregates 1-minute klines into 15-minute klines.
func (imp *Importer) GenerateKlines15m(ctx context.Context, symbol string) (int64, error) {
	q := fmt.Sprintf(`
		INSERT OR IGNORE INTO klines_15m (symbol, datetime, trading_day, open, high, low, close, volume, open_oi, close_oi)
		SELECT
			'%s',
			bar_dt,
			FIRST(trading_day ORDER BY datetime),
			FIRST(open ORDER BY datetime),
			MAX(high),
			MIN(low),
			LAST(close ORDER BY datetime),
			SUM(volume),
			FIRST(open_oi ORDER BY datetime),
			LAST(close_oi ORDER BY datetime)
		FROM (
			SELECT *, (datetime / 900000000000) * 900000000000 AS bar_dt
			FROM klines_1m WHERE symbol = '%s'
		)
		GROUP BY bar_dt
		ORDER BY bar_dt`,
		symbol, symbol)

	result, err := imp.db.ExecContext(ctx, q)
	if err != nil {
		return 0, fmt.Errorf("generate klines_15m: %w", err)
	}
	n, _ := result.RowsAffected()
	return n, nil
}

// TableRowCount returns the number of rows for a symbol in a table.
func (imp *Importer) TableRowCount(ctx context.Context, table, symbol string) (int64, error) {
	if !isValidTable(table) {
		return 0, fmt.Errorf("invalid table: %s", table)
	}
	var count int64
	err := imp.db.QueryRowContext(ctx,
		fmt.Sprintf("SELECT COUNT(*) FROM %s WHERE symbol = ?", table), symbol).Scan(&count)
	return count, err
}

func isValidTable(t string) bool {
	switch t {
	case "ticks", "klines_1m", "klines_15m", "tick_meta":
		return true
	}
	return false
}

func nullInt(v sql.NullInt64) int64 {
	if v.Valid {
		return v.Int64
	}
	return 0
}

func nullStr(v sql.NullString) string {
	if v.Valid {
		return v.String
	}
	return ""
}

// ListImportedSymbols returns all symbols that have data in the ticks table.
func (imp *Importer) ListImportedSymbols(ctx context.Context) ([]string, error) {
	rows, err := imp.db.QueryContext(ctx, "SELECT DISTINCT symbol FROM ticks ORDER BY symbol")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var syms []string
	for rows.Next() {
		var s string
		rows.Scan(&s)
		syms = append(syms, s)
	}
	return syms, rows.Err()
}

// ClearTable removes all rows for a symbol from a table.
func (imp *Importer) ClearTable(ctx context.Context, table, symbol string) (int64, error) {
	if !isValidTable(table) {
		return 0, fmt.Errorf("invalid table: %s", table)
	}
	q := fmt.Sprintf("DELETE FROM %s WHERE symbol = ?", table)
	result, err := imp.db.ExecContext(ctx, q)
	if err != nil {
		return 0, err
	}
	n, _ := result.RowsAffected()
	return n, nil
}

// FullImportPipeline imports ticks from a file, generates 1m/15m klines,
// and rebuilds metadata — a one-shot import workflow.
func (imp *Importer) FullImportPipeline(ctx context.Context, filePath, symbol string, hasHeader bool) error {
	ext := strings.ToLower(filepath.Ext(filePath))

	logger.L.Infof("importing %s for %s from %s", ext, symbol, filePath)

	var n int64
	var err error
	switch ext {
	case ".csv":
		n, err = imp.ImportCSV(ctx, "ticks", filePath, symbol, hasHeader)
	case ".parquet":
		n, err = imp.ImportParquet(ctx, "ticks", filePath, symbol)
	default:
		return fmt.Errorf("unsupported file format: %s (use .csv or .parquet)", ext)
	}
	if err != nil {
		return fmt.Errorf("import ticks: %w", err)
	}
	logger.L.Infof("imported %d ticks for %s", n, symbol)

	n1m, err := imp.GenerateKlines1m(ctx, symbol)
	if err != nil {
		return fmt.Errorf("generate 1m klines: %w", err)
	}
	logger.L.Infof("generated %d 1m klines for %s", n1m, symbol)

	n15m, err := imp.GenerateKlines15m(ctx, symbol)
	if err != nil {
		return fmt.Errorf("generate 15m klines: %w", err)
	}
	logger.L.Infof("generated %d 15m klines for %s", n15m, symbol)

	if err := imp.RebuildMeta(ctx, []string{symbol}); err != nil {
		return err
	}

	logger.L.Infof("full import complete: %s → %d ticks, %d k1m, %d k15m", symbol, n, n1m, n15m)
	return nil
}
