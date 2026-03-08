package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	_ "github.com/duckdb/duckdb-go/v2"

	"github.com/yutiansut/alpha-market-service/pkg/logger"
	"github.com/yutiansut/alpha-market-service/pkg/storage"
)

func usage() {
	fmt.Fprintf(os.Stderr, `mdimport — DuckDB market data management tool

Usage:
  mdimport [flags] <command> [args]

Import Commands:
  import   <file> <symbol>     Import ticks from CSV/Parquet, generate klines, rebuild meta
  csv      <file> <symbol>     Import ticks from CSV only (no kline generation)
  parquet  <file> <symbol>     Import ticks from Parquet only (no kline generation)
  gen-k1m  <symbol>            Generate 1m klines from existing ticks
  gen-k15m <symbol>            Generate 15m klines from existing 1m klines
  meta     [symbol...]         Rebuild tick_meta for given symbols (all if omitted)

Query Commands:
  list                         List all symbols with data
  tables                       List all tables in the database
  count    <table> <symbol>    Show row count for a symbol in a table
  info     [symbol]            Show summary info (row counts across all tables)
  head     <table> <symbol> [n]  Show first N rows (default 10)
  tail     <table> <symbol> [n]  Show last N rows (default 10)
  query    <SQL>               Run a SELECT query and display results
  schema                       Show all table schemas

Management Commands:
  clear    <table> <symbol>    Delete all rows for a symbol from a table
  sql      <statement>         Execute arbitrary write SQL

Flags:
`)
	flag.PrintDefaults()
}

func main() {
	dbPath := flag.String("db", "./data/market.duckdb", "path to DuckDB file")
	logLevel := flag.String("log-level", "info", "log level")
	noHeader := flag.Bool("no-header", false, "CSV has no header row")
	flag.Usage = usage
	flag.Parse()

	logger.Init(*logLevel)
	defer logger.Sync()
	log := logger.L

	args := flag.Args()
	if len(args) == 0 {
		usage()
		os.Exit(1)
	}

	cmd := args[0]
	args = args[1:]

	readonly := cmd == "list" || cmd == "tables" || cmd == "count" || cmd == "info" ||
		cmd == "head" || cmd == "tail" || cmd == "query" || cmd == "schema"

	store, err := storage.NewDuckDBStore(*dbPath, readonly)
	if err != nil {
		log.Fatalf("open duckdb at %s: %v", *dbPath, err)
	}
	defer store.Close()

	imp := storage.NewImporter(store)
	ctx := context.Background()
	db := store.DB()

	switch cmd {
	// ── Import Commands ──
	case "import":
		if len(args) < 2 {
			log.Fatal("usage: mdimport import <file> <symbol>")
		}
		if err := imp.FullImportPipeline(ctx, args[0], args[1], !*noHeader); err != nil {
			log.Fatalf("import failed: %v", err)
		}

	case "csv":
		if len(args) < 2 {
			log.Fatal("usage: mdimport csv <file> <symbol>")
		}
		n, err := imp.ImportCSV(ctx, "ticks", args[0], args[1], !*noHeader)
		if err != nil {
			log.Fatalf("csv import failed: %v", err)
		}
		log.Infof("imported %d ticks", n)

	case "parquet":
		if len(args) < 2 {
			log.Fatal("usage: mdimport parquet <file> <symbol>")
		}
		n, err := imp.ImportParquet(ctx, "ticks", args[0], args[1])
		if err != nil {
			log.Fatalf("parquet import failed: %v", err)
		}
		log.Infof("imported %d ticks", n)

	case "gen-k1m":
		if len(args) < 1 {
			log.Fatal("usage: mdimport gen-k1m <symbol>")
		}
		n, err := imp.GenerateKlines1m(ctx, args[0])
		if err != nil {
			log.Fatalf("gen-k1m failed: %v", err)
		}
		log.Infof("generated %d 1m klines for %s", n, args[0])

	case "gen-k15m":
		if len(args) < 1 {
			log.Fatal("usage: mdimport gen-k15m <symbol>")
		}
		n, err := imp.GenerateKlines15m(ctx, args[0])
		if err != nil {
			log.Fatalf("gen-k15m failed: %v", err)
		}
		log.Infof("generated %d 15m klines for %s", n, args[0])

	case "meta":
		var symbols []string
		if len(args) > 0 {
			symbols = args
		} else {
			symbols, err = imp.ListImportedSymbols(ctx)
			if err != nil {
				log.Fatalf("list symbols: %v", err)
			}
		}
		if err := imp.RebuildMeta(ctx, symbols); err != nil {
			log.Fatalf("rebuild meta: %v", err)
		}

	// ── Query Commands ──
	case "list":
		syms, err := imp.ListImportedSymbols(ctx)
		if err != nil {
			log.Fatalf("list: %v", err)
		}
		if len(syms) == 0 {
			fmt.Println("(no data)")
		} else {
			fmt.Println(strings.Join(syms, "\n"))
		}

	case "tables":
		if err := queryAndPrintRaw(ctx, db, "SELECT table_name, estimated_size, column_count FROM duckdb_tables() ORDER BY table_name"); err != nil {
			log.Fatalf("tables: %v", err)
		}

	case "count":
		if len(args) < 2 {
			log.Fatal("usage: mdimport count <table> <symbol>")
		}
		n, err := imp.TableRowCount(ctx, args[0], args[1])
		if err != nil {
			log.Fatalf("count: %v", err)
		}
		fmt.Printf("%s.%s: %d rows\n", args[0], args[1], n)

	case "info":
		cmdInfo(ctx, db, imp, args)

	case "head":
		if len(args) < 2 {
			log.Fatal("usage: mdimport head <table> <symbol> [n]")
		}
		n := 10
		if len(args) >= 3 {
			n, _ = strconv.Atoi(args[2])
			if n <= 0 {
				n = 10
			}
		}
		q := fmt.Sprintf("SELECT * FROM %s WHERE symbol = ? ORDER BY datetime ASC LIMIT ?", args[0])
		if err := queryAndPrint(ctx, db, q, args[0], args[1], n); err != nil {
			log.Fatalf("head: %v", err)
		}

	case "tail":
		if len(args) < 2 {
			log.Fatal("usage: mdimport tail <table> <symbol> [n]")
		}
		n := 10
		if len(args) >= 3 {
			n, _ = strconv.Atoi(args[2])
			if n <= 0 {
				n = 10
			}
		}
		q := fmt.Sprintf(
			"SELECT * FROM (SELECT * FROM %s WHERE symbol = ? ORDER BY datetime DESC LIMIT ?) sub ORDER BY datetime ASC",
			args[0])
		if err := queryAndPrint(ctx, db, q, args[0], args[1], n); err != nil {
			log.Fatalf("tail: %v", err)
		}

	case "query":
		if len(args) < 1 {
			log.Fatal("usage: mdimport query '<SELECT ...>'")
		}
		stmt := strings.Join(args, " ")
		if err := queryAndPrintRaw(ctx, db, stmt); err != nil {
			log.Fatalf("query: %v", err)
		}

	case "schema":
		cmdSchema(ctx, db)

	// ── Management Commands ──
	case "clear":
		if len(args) < 2 {
			log.Fatal("usage: mdimport clear <table> <symbol>")
		}
		n, err := imp.ClearTable(ctx, args[0], args[1])
		if err != nil {
			log.Fatalf("clear: %v", err)
		}
		log.Infof("deleted %d rows from %s for %s", n, args[0], args[1])

	case "sql":
		if len(args) < 1 {
			log.Fatal("usage: mdimport sql '<SQL statement>'")
		}
		stmt := strings.Join(args, " ")
		n, err := imp.ImportRawSQL(ctx, stmt)
		if err != nil {
			log.Fatalf("sql exec: %v", err)
		}
		log.Infof("affected %d rows", n)

	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n", cmd)
		usage()
		os.Exit(1)
	}
}

// cmdInfo prints a summary of all symbols (or a specific one).
func cmdInfo(ctx context.Context, db *sql.DB, imp *storage.Importer, args []string) {
	var symbols []string
	var err error
	if len(args) > 0 {
		symbols = args
	} else {
		symbols, err = imp.ListImportedSymbols(ctx)
		if err != nil {
			fmt.Fprintf(os.Stderr, "list symbols: %v\n", err)
			os.Exit(1)
		}
	}

	if len(symbols) == 0 {
		fmt.Println("(no data)")
		return
	}

	tw := tabwriter.NewWriter(os.Stdout, 2, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "SYMBOL\tTICKS\tKLINES_1M\tKLINES_15M\tFIRST_TICK\tLAST_TICK")

	for _, sym := range symbols {
		var ticks, k1m, k15m int64
		db.QueryRowContext(ctx, "SELECT COUNT(*) FROM ticks WHERE symbol = ?", sym).Scan(&ticks)
		db.QueryRowContext(ctx, "SELECT COUNT(*) FROM klines_1m WHERE symbol = ?", sym).Scan(&k1m)
		db.QueryRowContext(ctx, "SELECT COUNT(*) FROM klines_15m WHERE symbol = ?", sym).Scan(&k15m)

		var firstDt, lastDt sql.NullInt64
		db.QueryRowContext(ctx, "SELECT MIN(datetime) FROM ticks WHERE symbol = ?", sym).Scan(&firstDt)
		db.QueryRowContext(ctx, "SELECT MAX(datetime) FROM ticks WHERE symbol = ?", sym).Scan(&lastDt)

		first, last := "-", "-"
		if firstDt.Valid {
			first = time.Unix(0, firstDt.Int64).Format("2006-01-02 15:04:05")
		}
		if lastDt.Valid {
			last = time.Unix(0, lastDt.Int64).Format("2006-01-02 15:04:05")
		}

		fmt.Fprintf(tw, "%s\t%d\t%d\t%d\t%s\t%s\n", sym, ticks, k1m, k15m, first, last)
	}
	tw.Flush()
}

// cmdSchema prints table column info.
func cmdSchema(ctx context.Context, db *sql.DB) {
	tables := []string{"ticks", "klines_1m", "klines_15m", "tick_meta"}
	for _, table := range tables {
		fmt.Printf("── %s ──\n", table)
		rows, err := db.QueryContext(ctx,
			fmt.Sprintf("SELECT column_name, data_type, is_nullable FROM information_schema.columns WHERE table_name = '%s' ORDER BY ordinal_position", table))
		if err != nil {
			fmt.Printf("  (error: %v)\n\n", err)
			continue
		}
		tw := tabwriter.NewWriter(os.Stdout, 2, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "  COLUMN\tTYPE\tNULLABLE")
		for rows.Next() {
			var col, dtype, nullable string
			rows.Scan(&col, &dtype, &nullable)
			fmt.Fprintf(tw, "  %s\t%s\t%s\n", col, dtype, nullable)
		}
		rows.Close()
		tw.Flush()
		fmt.Println()
	}
}

// queryAndPrint runs a parameterized query for head/tail commands.
func queryAndPrint(ctx context.Context, db *sql.DB, q, table, symbol string, limit int) error {
	if !isValidTableName(table) {
		return fmt.Errorf("invalid table: %s", table)
	}
	rows, err := db.QueryContext(ctx, q, symbol, limit)
	if err != nil {
		return err
	}
	defer rows.Close()
	return printRows(rows)
}

// queryAndPrintRaw runs a raw SQL query and prints results.
func queryAndPrintRaw(ctx context.Context, db *sql.DB, q string) error {
	rows, err := db.QueryContext(ctx, q)
	if err != nil {
		return err
	}
	defer rows.Close()
	return printRows(rows)
}

// printRows formats sql.Rows as a tab-aligned table to stdout.
func printRows(rows *sql.Rows) error {
	cols, err := rows.Columns()
	if err != nil {
		return err
	}

	tw := tabwriter.NewWriter(os.Stdout, 2, 4, 2, ' ', 0)
	fmt.Fprintln(tw, strings.Join(cols, "\t"))

	vals := make([]interface{}, len(cols))
	ptrs := make([]interface{}, len(cols))
	for i := range vals {
		ptrs[i] = &vals[i]
	}

	count := 0
	for rows.Next() {
		if err := rows.Scan(ptrs...); err != nil {
			return err
		}
		parts := make([]string, len(cols))
		for i, v := range vals {
			parts[i] = formatValue(v)
		}
		fmt.Fprintln(tw, strings.Join(parts, "\t"))
		count++
	}
	tw.Flush()
	fmt.Printf("\n(%d rows)\n", count)
	return rows.Err()
}

func formatValue(v interface{}) string {
	if v == nil {
		return "NULL"
	}
	switch val := v.(type) {
	case []byte:
		return string(val)
	case float64:
		if val == float64(int64(val)) {
			return fmt.Sprintf("%.0f", val)
		}
		return fmt.Sprintf("%g", val)
	case int64:
		return strconv.FormatInt(val, 10)
	case int32:
		return strconv.FormatInt(int64(val), 10)
	default:
		return fmt.Sprintf("%v", val)
	}
}

func isValidTableName(t string) bool {
	switch t {
	case "ticks", "klines_1m", "klines_15m", "tick_meta":
		return true
	}
	return false
}
