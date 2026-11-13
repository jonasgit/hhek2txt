//-*- coding: utf-8 -*-

// About: A converter from MS Access/Jet database created by
// Hogia Hemekonomi (mid 1990's) to text. Probably only useful for
// debugging of wHHEK or possibly archiving.

// System Requirements: Windows 10 or later (required by Go 1.26)

// Prepare: install git
// Prepare: install Go (see go.mod for the required version)
// Build: must be built as a 32-bit binary (the Access/Jet driver is
//   not available to 64-bit processes):
//   set GOARCH=386
//   go build
// Run: ./hhek2txt.exe -help
// Run: ./hhek2txt.exe -optin=hemekonomi.mdb

package main

import (
	"database/sql"
	"encoding/hex"
	"flag"
	"fmt"
	"math"
	"os"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"time"

	"golang.org/x/text/encoding/charmap"

	"github.com/go-ole/go-ole"
	_ "github.com/go-ole/go-ole/oleutil"
	_ "github.com/mattn/go-adodb"
)

// toUtf8 decodes a Windows-1252 byte string. If decoding fails the raw
// bytes are returned as-is (the hex dump printed alongside still shows
// the exact content).
func toUtf8(in_buf []byte) string {
	buf, err := charmap.Windows1252.NewDecoder().Bytes(in_buf)
	if err != nil {
		return string(in_buf)
	}
	return string(buf)
}

// fileExists checks if a file exists and is not a directory before we
// try using it to prevent further errors.
func fileExists(filename string) bool {
	info, err := os.Stat(filename)
	if err != nil {
		return false
	}
	return !info.IsDir()
}

// quoteConnValue quotes a value for use in an OLE DB connection string,
// so that characters such as ';' in a file path do not break it.
func quoteConnValue(value string) string {
	if !strings.ContainsAny(value, ";'\"=") && strings.TrimSpace(value) == value {
		return value
	}
	if !strings.Contains(value, "\"") {
		return "\"" + value + "\""
	}
	// Contains a double quote: use single quotes, doubling any single quotes.
	return "'" + strings.ReplaceAll(value, "'", "''") + "'"
}

// quoteIdent brackets a Jet SQL identifier so reserved words (e.g. Text)
// and names with non-ASCII letters (e.g. LÅN) are always accepted.
func quoteIdent(name string) string {
	return "[" + strings.ReplaceAll(name, "]", "]]") + "]"
}

func GetTables(db *sql.DB) ([]string, map[string][]string) {
	fmt.Println("Get Tables.")

	tables := []string{"DtbVer", "Personer", "BetalKonton", "Betalningar", "Överföringar", "Konton", "LÅN", "Platser", "Budget", "Transaktioner"}
	cols := map[string][]string{
		"DtbVer":        {"VerNum", "Benämning", "Losenord"},
		"Personer":      {"Namn", "Född", "Kön", "Löpnr"},
		"BetalKonton":   {"Konto", "Kontonummer", "Kundnummer", "Sigillnummer", "Löpnr"},
		"Betalningar":   {"FrånKonto", "TillPlats", "Typ", "Datum", "Vad", "Vem", "Belopp", "Text", "Löpnr", "Ranta", "FastAmort", "RorligAmort", "OvrUtg", "LanLopnr", "Grey"},
		"Överföringar":  {"FrånKonto", "TillKonto", "Belopp", "Datum", "HurOfta", "Vad", "Vem", "Löpnr", "Kontrollnr", "TillDatum", "Rakning"},
		"Konton":        {"KontoNummer", "Benämning", "Saldo", "StartSaldo", "StartManad", "Löpnr", "SaldoArsskifte", "ArsskifteManad"},
		"LÅN":           {"Langivare", "EgenBeskrivn", "LanNummer", "TotLanebelopp", "StartDatum", "RegDatum", "RantJustDatum", "SlutBetDatum", "AktLaneskuld", "RorligDel", "FastDel", "FastRanta", "RorligRanta", "HurOfta", "Ranta", "FastAmort", "RorligAmort", "OvrUtg", "Löpnr", "Rakning", "Vem", "FrånKonto", "Grey", "Anteckningar", "BudgetRanta", "BudgetAmort", "BudgetOvriga"},
		"Platser":       {"Namn", "Gironummer", "Typ", "RefKonto", "Löpnr"},
		"Budget":        {"Typ", "Inkomst", "HurOfta", "StartMånad", "Jan", "Feb", "Mar", "Apr", "Maj", "Jun", "Jul", "Aug", "Sep", "Okt", "Nov", "Dec", "Kontrollnr", "Löpnr"},
		"Transaktioner": {"FrånKonto", "TillKonto", "Typ", "Datum", "Vad", "Vem", "Belopp", "Löpnr", "Saldo", "Fastöverföring", "Text"}}

	return tables, cols
}

// printValue prints one column value. dbType is the driver's ADO type name
// (e.g. ADCURRENCY), used to tell apart types that scan to the same Go type.
func printValue(key string, dbType string, val interface{}) {
	switch v := val.(type) {
	case nil:
		fmt.Println("Key:", key, "Value : NULL")
	case float64:
		switch dbType {
		case "ADCURRENCY":
			fmt.Println("Key:", key, "Value currency:", v)
		case "ADDATE":
			// Selected as CDbl(...), see selectExpr.
			fmt.Println("Key:", key, "Value Date:", oleDate(v).Format("2006-01-02 15:04:05"))
		case "ADSINGLE":
			// The driver widens Single to float64; format with float32
			// precision so 0.1 prints as 0.1, not 0.10000000149011612.
			fmt.Println("Key:", key, "Value f32:", strconv.FormatFloat(v, 'g', -1, 32))
		default:
			fmt.Println("Key:", key, "Value f64:", v)
		}
	case []byte:
		// hex.Dump output already ends with a newline.
		fmt.Print("Key: ", key, " Value uint8string: '"+toUtf8(v)+"' "+hex.Dump(v))
	case int64:
		if dbType == "ADBOOLEAN" {
			// Selected as CInt(...), see selectExpr.
			fmt.Println("Key:", key, "Value BOOL:", v != 0)
		} else {
			fmt.Println("Key:", key, "Value int64:", v)
		}
	case int32:
		fmt.Println("Key:", key, "Value int32:", v)
	case int8:
		fmt.Println("Key:", key, "Value int8:", v)
	case uint8:
		fmt.Println("Key:", key, "Value uint8:", v)
	case uint16:
		fmt.Println("Key:", key, "Value uint16:", v)
	case uint32:
		fmt.Println("Key:", key, "Value uint32:", v)
	case uint64:
		fmt.Println("Key:", key, "Value uint64:", v)
	case bool:
		fmt.Println("Key:", key, "Value BOOL:", v)
	case time.Time:
		fmt.Println("Key:", key, "Value Date:", v.Format("2006-01-02 15:04:05"))
	case string:
		fmt.Print("Key: ", key, " Value String: '"+v+"' "+hex.Dump([]byte(v)))
	default:
		fmt.Println("Key:", key, "Value Unhandled Type:", reflect.TypeOf(val), "Value:", fmt.Sprintf("%v", val))
	}
}

// oleDate converts an OLE Automation date (days since 1899-12-30, the
// fraction being the time of day regardless of sign) to a time.Time in UTC.
// Jet dates carry no time zone, so UTC avoids shifting wall-clock times
// that fall in a local DST gap.
func oleDate(v float64) time.Time {
	days, frac := math.Modf(v)
	secs := math.Round(math.Abs(frac) * 86400)
	return time.Date(1899, 12, 30+int(days), 0, 0, int(secs), 0, time.UTC)
}

// selectExpr returns the SELECT expression for a column. go-adodb v0.0.1
// decodes some types wrongly, so those are converted in SQL first:
//   - Yes/No: the driver reads the 16-bit VT_BOOL as 64 bits, so stray
//     bytes turn false into true. CInt yields a correctly decoded Integer.
//   - Date/Time: the driver builds the time in the local zone, shifting
//     times in a DST gap. CDbl yields the raw OLE date for oleDate.
func selectExpr(name, dbType string) string {
	q := quoteIdent(name)
	conv := ""
	switch dbType {
	case "ADBOOLEAN":
		conv = "CInt"
	case "ADDATE":
		conv = "CDbl"
	default:
		return q
	}
	// Jet's conversion functions turn NULL into 0, so keep NULL explicitly.
	return "IIF(" + q + " IS NULL, NULL, " + conv + "(" + q + ")) AS " + q
}

// tableSchema returns the column types of the expected columns, in
// col_names order, and reports any that are missing. Without this check,
// Jet treats an unknown column name as a query parameter and the query
// fails with an unhelpful "expected 1 arguments, got 0".
func tableSchema(db *sql.DB, tablename string, col_names []string) ([]*sql.ColumnType, error) {
	res, err := db.Query("SELECT * FROM " + quoteIdent(tablename) + " WHERE 1=0")
	if err != nil {
		return nil, fmt.Errorf("query %s: %w", tablename, err)
	}
	defer res.Close()
	actual, err := res.ColumnTypes()
	if err != nil {
		return nil, fmt.Errorf("column types %s: %w", tablename, err)
	}
	types := make([]*sql.ColumnType, len(col_names))
	var missing []string
	for i, want := range col_names {
		for _, have := range actual {
			if strings.EqualFold(want, have.Name()) {
				types[i] = have
				break
			}
		}
		if types[i] == nil {
			missing = append(missing, want)
		}
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("table %s: missing column(s): %s", tablename, strings.Join(missing, ", "))
	}
	return types, nil
}

func DumpTable(db *sql.DB, tablename string, col_names []string) error {
	fmt.Println("Dump Table:", tablename)

	columns, err := tableSchema(db, tablename, col_names)
	if err != nil {
		return err
	}
	dbTypes := make([]string, len(columns))
	for i, value := range columns {
		dbTypes[i] = value.DatabaseTypeName()
		scanType := "<nil>"
		if st := value.ScanType(); st != nil {
			scanType = st.String()
		}
		decprecision, decscale, decok := value.DecimalSize()
		length, lenok := value.Length()
		nullable, nullok := value.Nullable()

		fmt.Println("COLNAME: ", value.Name(),
			"DBTYP: ", dbTypes[i],
			"DEC(precision, scale, ok): ", decprecision, decscale, decok,
			"LEN(len, ok): ", length, lenok,
			"NULLABLE: ", nullable, nullok,
			"ScanType: ", scanType)
	}

	nummerTabeller := map[string]bool{
		"Personer":      true,
		"BetalKonton":   true,
		"Betalningar":   true,
		"Överföringar":  true,
		"Konton":        true,
		"LÅN":           true,
		"Platser":       true,
		"Budget":        true,
		"Transaktioner": true}

	exprs := make([]string, len(col_names))
	for i, name := range col_names {
		exprs[i] = selectExpr(name, dbTypes[i])
	}
	sqlStmt := "SELECT " + strings.Join(exprs, ",") + " FROM " + quoteIdent(tablename)
	if nummerTabeller[tablename] {
		sqlStmt += " ORDER BY " + quoteIdent("Löpnr")
	}
	fmt.Println("EXEC: ", sqlStmt)

	res, err := db.Query(sqlStmt)
	if err != nil {
		return fmt.Errorf("query %s: %w", tablename, err)
	}
	defer res.Close()

	resCols, err := res.Columns()
	if err != nil {
		return fmt.Errorf("columns %s: %w", tablename, err)
	}
	if len(resCols) != len(col_names) {
		return fmt.Errorf("table %s: expected %d columns, driver returned %d", tablename, len(col_names), len(resCols))
	}

	cols := make([]interface{}, len(col_names))
	colPtrs := make([]interface{}, len(col_names))
	for i := range cols {
		colPtrs[i] = &cols[i]
	}

	for res.Next() {
		if err := res.Scan(colPtrs...); err != nil {
			return fmt.Errorf("scan %s: %w", tablename, err)
		}
		// Columns come back in SELECT order, so index directly rather
		// than looking up by the driver-reported name.
		for i, key := range col_names {
			printValue(key, dbTypes[i], cols[i])
		}
		fmt.Println(" ")
	}
	if err := res.Err(); err != nil {
		return fmt.Errorf("reading rows of %s: %w", tablename, err)
	}
	return nil
}

func run() int {
	optinPtr := flag.String("optin", "", "Hogia Hemekonomi database filename (*.mdb)")

	flag.Parse()

	if *optinPtr == "" {
		flag.Usage()
		return 1
	}
	if flag.NArg() > 0 {
		fmt.Fprintln(os.Stderr, "unexpected arguments:", strings.Join(flag.Args(), " "))
		flag.Usage()
		return 1
	}

	// The database is read through COM/ADO and the Jet OLEDB provider,
	// which only exist on Windows; go-ole's non-Windows stubs fail with an
	// empty error message, so say what is wrong up front.
	if runtime.GOOS != "windows" {
		fmt.Fprintln(os.Stderr, "hhek2txt requires Windows: it reads the database through COM/ADO and the Microsoft.Jet.OLEDB.4.0 provider (build with GOOS=windows GOARCH=386)")
		return 2
	}

	filename := *optinPtr
	if !fileExists(filename) {
		fmt.Fprintln(os.Stderr, filename+": file does not exist (or is a directory)")
		flag.Usage()
		return 1
	}

	// COM apartments are per OS thread; keep this goroutine (and so every
	// COM call made through the driver) on the thread that initialized it.
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	if err := ole.CoInitialize(0); err != nil {
		// S_FALSE (already initialized) is reported as an error by go-ole
		// but is harmless; anything else means COM is unusable.
		if oleErr, ok := err.(*ole.OleError); !ok || oleErr.Code() != 1 {
			fmt.Fprintln(os.Stderr, "CoInitialize:", err)
			return 2
		}
	}
	defer ole.CoUninitialize()

	provider := "Microsoft.Jet.OLEDB.4.0"
	db, err := sql.Open("adodb", "Provider="+provider+";Data Source="+quoteConnValue(filename)+";")
	if err != nil {
		fmt.Fprintln(os.Stderr, "open", err)
		return 2
	}
	defer db.Close()
	// A single connection keeps all COM work on this goroutine's thread.
	db.SetMaxOpenConns(1)

	if err := db.Ping(); err != nil {
		fmt.Fprintln(os.Stderr, "open", filename+":", err)
		return 2
	}

	// GET TABLES
	tables, cols := GetTables(db)

	// DUMP TABLE
	// Keep going after a failed table (e.g. a table or column missing in
	// another Hemekonomi version) so the rest of the database is still
	// dumped; report failure in the exit code.
	exitCode := 0
	for _, value := range tables {
		if err := DumpTable(db, value, cols[value]); err != nil {
			fmt.Fprintln(os.Stderr, "ERROR:", err)
			exitCode = 2
		}
	}
	return exitCode
}

func main() {
	os.Exit(run())
}
