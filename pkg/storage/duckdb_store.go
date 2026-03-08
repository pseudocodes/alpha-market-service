package storage

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/yutiansut/alpha-market-service/pkg/logger"
	"github.com/yutiansut/alpha-market-service/pkg/model"
)

type DuckDBStore struct {
	db       *sql.DB
	mu       sync.RWMutex
	readonly bool
	tmpDir   string // non-empty when using a temp copy for readonly access
	ckptStop chan struct{}
	ckptDone chan struct{}
}

func NewDuckDBStore(dbPath string, readonly bool) (*DuckDBStore, error) {
	if readonly {
		return openReadOnly(dbPath)
	}

	dir := filepath.Dir(dbPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create data dir: %w", err)
	}

	db, err := sql.Open("duckdb", dbPath)
	if err != nil {
		return nil, fmt.Errorf("open duckdb: %w", err)
	}
	db.SetMaxOpenConns(4)

	store := &DuckDBStore{db: db, readonly: false}

	if err := InitSchema(context.Background(), db); err != nil {
		db.Close()
		return nil, err
	}

	return store, nil
}

// openReadOnly tries to open the database in read-only mode. DuckDB does not
// allow a reader process when another process holds a read-write lock on the
// same file. When a lock conflict is detected, the function copies the main
// database file to a temp directory and opens the copy instead. The copy
// reflects the last checkpoint and may not include recent WAL writes.
func openReadOnly(dbPath string) (*DuckDBStore, error) {
	absPath, err := filepath.Abs(dbPath)
	if err != nil {
		return nil, fmt.Errorf("resolve db path: %w", err)
	}

	dsn := absPath + "?access_mode=READ_ONLY"
	db, err := sql.Open("duckdb", dsn)
	if err == nil {
		db.SetMaxOpenConns(1)
		return &DuckDBStore{db: db, readonly: true}, nil
	}

	if !strings.Contains(err.Error(), "Could not set lock") {
		return nil, fmt.Errorf("open duckdb: %w", err)
	}

	logger.L.Warnf("database is locked by another process, opening a snapshot copy (recent WAL writes may not be visible)")

	tmpDir, copyErr := os.MkdirTemp("", "mdimport-readonly-*")
	if copyErr != nil {
		return nil, fmt.Errorf("create temp dir: %w", copyErr)
	}

	baseName := filepath.Base(absPath)
	tmpPath := filepath.Join(tmpDir, baseName)
	if copyErr = copyFile(absPath, tmpPath); copyErr != nil {
		os.RemoveAll(tmpDir)
		return nil, fmt.Errorf("copy db for readonly: %w", copyErr)
	}

	walPath := absPath + ".wal"
	if _, statErr := os.Stat(walPath); statErr == nil {
		if copyErr = copyFile(walPath, filepath.Join(tmpDir, baseName+".wal")); copyErr != nil {
			os.RemoveAll(tmpDir)
			return nil, fmt.Errorf("copy wal for readonly: %w", copyErr)
		}
	}

	db, err = sql.Open("duckdb", tmpPath+"?access_mode=READ_ONLY")
	if err != nil {
		os.RemoveAll(tmpDir)
		return nil, fmt.Errorf("open copied db: %w", err)
	}
	db.SetMaxOpenConns(1)

	return &DuckDBStore{db: db, readonly: true, tmpDir: tmpDir}, nil
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	defer out.Close()

	if _, err = io.Copy(out, in); err != nil {
		return err
	}
	return out.Close()
}

func (s *DuckDBStore) Close() error {
	s.StopCheckpointer()
	err := s.db.Close()
	if s.tmpDir != "" {
		os.RemoveAll(s.tmpDir)
	}
	return err
}

// StartCheckpointer runs a background goroutine that executes CHECKPOINT
// periodically, flushing the WAL to the main database file. This ensures the
// .duckdb file stays reasonably up-to-date for external readonly tools.
func (s *DuckDBStore) StartCheckpointer(interval time.Duration) {
	if s.readonly {
		return
	}
	s.ckptStop = make(chan struct{})
	s.ckptDone = make(chan struct{})
	go func() {
		defer close(s.ckptDone)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if _, err := s.db.Exec("CHECKPOINT"); err != nil {
					logger.L.Warnf("periodic checkpoint failed: %v", err)
				} else {
					logger.L.Debugf("periodic checkpoint completed")
				}
			case <-s.ckptStop:
				if _, err := s.db.Exec("CHECKPOINT"); err != nil {
					logger.L.Warnf("final checkpoint failed: %v", err)
				}
				return
			}
		}
	}()
	logger.L.Infof("checkpoint scheduler started, interval=%v", interval)
}

func (s *DuckDBStore) StopCheckpointer() {
	if s.ckptStop == nil {
		return
	}
	close(s.ckptStop)
	<-s.ckptDone
	s.ckptStop = nil
}

func (s *DuckDBStore) DB() *sql.DB {
	return s.db
}

// SymbolMeta holds per-symbol state for volume delta and trading day tracking.
type SymbolMeta struct {
	Symbol         string
	LastTradingDay string
	LastCumVolume  int64
}

func (s *DuckDBStore) LoadAllMeta(ctx context.Context) (map[string]*SymbolMeta, error) {
	rows, err := s.db.QueryContext(ctx,
		"SELECT symbol, last_trading_day, last_cum_volume FROM tick_meta")
	if err != nil {
		return nil, fmt.Errorf("query tick_meta: %w", err)
	}
	defer rows.Close()

	result := make(map[string]*SymbolMeta)
	for rows.Next() {
		m := &SymbolMeta{}
		if err := rows.Scan(&m.Symbol, &m.LastTradingDay, &m.LastCumVolume); err != nil {
			return nil, fmt.Errorf("scan tick_meta: %w", err)
		}
		result[m.Symbol] = m
	}
	return result, rows.Err()
}

func (s *DuckDBStore) UpsertMeta(ctx context.Context, m *SymbolMeta) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO tick_meta (symbol, last_trading_day, last_cum_volume)
		 VALUES (?, ?, ?)
		 ON CONFLICT (symbol) DO UPDATE SET
		   last_trading_day = excluded.last_trading_day,
		   last_cum_volume = excluded.last_cum_volume`,
		m.Symbol, m.LastTradingDay, m.LastCumVolume)
	return err
}

// WriteItem represents a batch write item.
type WriteItem struct {
	Type   WriteItemType
	Symbol string
	Tick   *model.Tick
	Kline  *model.Kline
	Table  string // "klines_1m" or "klines_15m"
	Meta   *SymbolMeta
}

type WriteItemType int

const (
	WriteItemTick  WriteItemType = 1
	WriteItemKline WriteItemType = 2
	WriteItemMeta  WriteItemType = 3
)

// BatchWriter runs in its own goroutine, consuming items from writeCh.
type BatchWriter struct {
	store    *DuckDBStore
	writeCh  chan WriteItem
	batchSz  int
	flushMs  int
	stopCh   chan struct{}
	doneCh   chan struct{}
}

func NewBatchWriter(store *DuckDBStore, batchSize, flushMs int) *BatchWriter {
	return &BatchWriter{
		store:   store,
		writeCh: make(chan WriteItem, batchSize*4),
		batchSz: batchSize,
		flushMs: flushMs,
		stopCh:  make(chan struct{}),
		doneCh:  make(chan struct{}),
	}
}

func (bw *BatchWriter) WriteCh() chan<- WriteItem {
	return bw.writeCh
}

func (bw *BatchWriter) Start() {
	go bw.run()
}

func (bw *BatchWriter) Stop() {
	close(bw.stopCh)
	<-bw.doneCh
}

func (bw *BatchWriter) run() {
	defer close(bw.doneCh)

	ticker := time.NewTicker(time.Duration(bw.flushMs) * time.Millisecond)
	defer ticker.Stop()

	batch := make([]WriteItem, 0, bw.batchSz)

	flush := func() {
		if len(batch) == 0 {
			return
		}
		ctx := context.Background()
		if err := bw.flushBatch(ctx, batch); err != nil {
			logger.L.Errorf("duckdb batch write error: %v", err)
		}
		batch = batch[:0]
	}

	for {
		select {
		case item, ok := <-bw.writeCh:
			if !ok {
				flush()
				return
			}
			batch = append(batch, item)
			if len(batch) >= bw.batchSz {
				flush()
			}
		case <-ticker.C:
			flush()
		case <-bw.stopCh:
			for {
				select {
				case item := <-bw.writeCh:
					batch = append(batch, item)
				default:
					flush()
					return
				}
			}
		}
	}
}

func (bw *BatchWriter) flushBatch(ctx context.Context, items []WriteItem) error {
	tx, err := bw.store.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback()

	for _, item := range items {
		switch item.Type {
		case WriteItemTick:
			if err := insertTick(ctx, tx, item.Symbol, item.Tick); err != nil {
				return err
			}
		case WriteItemKline:
			if err := insertKline(ctx, tx, item.Table, item.Symbol, item.Kline); err != nil {
				return err
			}
		case WriteItemMeta:
			if err := upsertMetaTx(ctx, tx, item.Meta); err != nil {
				return err
			}
		}
	}

	return tx.Commit()
}

func insertTick(ctx context.Context, tx *sql.Tx, symbol string, t *model.Tick) error {
	_, err := tx.ExecContext(ctx,
		`INSERT OR IGNORE INTO ticks (symbol, datetime, trading_day, last_price,
		  highest_price, lowest_price, tick_high, tick_low, average,
		  ask_price1, ask_volume1, bid_price1, bid_volume1,
		  ask_price2, ask_volume2, bid_price2, bid_volume2,
		  ask_price3, ask_volume3, bid_price3, bid_volume3,
		  ask_price4, ask_volume4, bid_price4, bid_volume4,
		  ask_price5, ask_volume5, bid_price5, bid_volume5,
		  volume, amount, open_interest)
		 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		symbol, t.Datetime, t.TradingDay, t.LastPrice,
		t.HighestPrice, t.LowestPrice, t.TickHigh, t.TickLow, t.Average,
		t.AskPrice1, t.AskVolume1, t.BidPrice1, t.BidVolume1,
		t.AskPrice2, t.AskVolume2, t.BidPrice2, t.BidVolume2,
		t.AskPrice3, t.AskVolume3, t.BidPrice3, t.BidVolume3,
		t.AskPrice4, t.AskVolume4, t.BidPrice4, t.BidVolume4,
		t.AskPrice5, t.AskVolume5, t.BidPrice5, t.BidVolume5,
		t.Volume, t.Amount, t.OpenInterest)
	return err
}

func insertKline(ctx context.Context, tx *sql.Tx, table, symbol string, k *model.Kline) error {
	q := fmt.Sprintf(
		`INSERT OR IGNORE INTO %s (symbol, datetime, trading_day, open, high, low, close, volume, open_oi, close_oi)
		 VALUES (?,?,?,?,?,?,?,?,?,?)`, table)
	_, err := tx.ExecContext(ctx, q,
		symbol, k.Datetime, "", k.Open, k.High, k.Low, k.Close, k.Volume, k.OpenOI, k.CloseOI)
	return err
}

func upsertMetaTx(ctx context.Context, tx *sql.Tx, m *SymbolMeta) error {
	_, err := tx.ExecContext(ctx,
		`INSERT INTO tick_meta (symbol, last_trading_day, last_cum_volume)
		 VALUES (?, ?, ?)
		 ON CONFLICT (symbol) DO UPDATE SET
		   last_trading_day = excluded.last_trading_day,
		   last_cum_volume = excluded.last_cum_volume`,
		m.Symbol, m.LastTradingDay, m.LastCumVolume)
	return err
}
