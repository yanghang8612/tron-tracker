package database

import (
	"reflect"
	"strings"
	"testing"

	"tron-tracker/config"
	"tron-tracker/database/models"
)

func TestExtractTxTableDates(t *testing.T) {
	sql := `
		-- transactions_250101 in comment should be ignored
		SELECT t.type, 'transactions_250102' AS literal
		FROM transactions_251130 t
		JOIN ` + "`transactions_251201`" + ` u ON u.id = t.id
		JOIN chargers c ON c.address = t.to_addr
		WHERE t.method <> 'transactions_250103' /* transactions_250104 */
	`
	got := extractTxTableDates(sql)
	want := []string{"251130", "251201"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestQueryNeedsMySQLAttach(t *testing.T) {
	archived := map[string]bool{
		"transactions_251130": true,
		"transactions_251201": true,
	}

	cases := []struct {
		name string
		sql  string
		want bool
	}{
		{
			name: "pure cold single table",
			sql:  "SELECT type, COUNT(*) FROM transactions_251130 GROUP BY type",
			want: false,
		},
		{
			name: "pure cold UNION ALL with TRIM FROM",
			sql:  "SELECT TRIM('0' FROM amount) FROM transactions_251130 UNION ALL SELECT amount FROM transactions_251201",
			want: false,
		},
		{
			name: "pure cold CTE",
			sql:  "WITH base AS (SELECT owner_addr FROM transactions_251130) SELECT owner_addr FROM base LIMIT 10",
			want: false,
		},
		{
			name: "hybrid join chargers",
			sql:  "SELECT c.exchange_name, COUNT(*) FROM transactions_251130 t JOIN chargers c ON c.address = t.to_addr GROUP BY c.exchange_name",
			want: true,
		},
		{
			name: "hybrid comma join",
			sql:  "SELECT COUNT(*) FROM transactions_251130 t, exchanges e WHERE t.to_addr = e.address",
			want: true,
		},
		{
			name: "hybrid union with hot tx table",
			sql:  "SELECT id FROM transactions_251130 UNION ALL SELECT id FROM transactions_261129",
			want: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := queryNeedsMySQLAttach(tc.sql, archived); got != tc.want {
				t.Fatalf("got %v, want %v for SQL: %s", got, tc.want, tc.sql)
			}
		})
	}
}

func TestValidateDuckDBUserSQL(t *testing.T) {
	allowed := []string{
		"SELECT COUNT(*) FROM transactions_251130 WHERE method = 'read_csv'",
		"WITH a AS (SELECT * FROM transactions_251130 LIMIT 5) SELECT * FROM a",
		"DESCRIBE transactions_251130",
	}
	for _, q := range allowed {
		if err := validateDuckDBUserSQL(q); err != nil {
			t.Fatalf("unexpected error for %q: %v", q, err)
		}
	}

	blocked := []string{
		"SELECT * FROM read_csv('/etc/passwd')",
		"SELECT * FROM read_parquet('/tmp/x.parquet')",
		"SELECT * FROM transactions_251130 WHERE EXISTS (SELECT 1 FROM glob('*'))",
		"ATTACH '/tmp/a.db' AS x",
		"PRAGMA show_tables",
		"COPY transactions_251130 TO '/tmp/out.csv'",
	}
	for _, q := range blocked {
		if err := validateDuckDBUserSQL(q); err == nil {
			t.Fatalf("expected error for blocked SQL %q", q)
		}
	}
}

func TestNormalizeMySQLForDuckDB(t *testing.T) {
	in := "SELECT `id`, CAST(amount AS UNSIGNED), CAST(fee AS SIGNED), CAST(fee AS CHAR(32)), " +
		"SUM(CAST(amount AS DECIMAL(65, 0))) FROM `transactions_251130` t " +
		"FORCE INDEX (idx_transactions_251130_type) WHERE method = 'FORCE INDEX (x) AS UNSIGNED'; "
	out := normalizeMySQLForDuckDB(in)
	for _, want := range []string{
		`"id"`,
		`AS UBIGINT`,
		`AS BIGINT`,
		`AS VARCHAR`,
		`AS DECIMAL(38, 0)`,
		`FROM "transactions_251130" t`,
		`'FORCE INDEX (x) AS UNSIGNED'`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("normalized SQL missing %q:\n%s", want, out)
		}
	}
	if strings.Contains(out, "FORCE INDEX (idx_") || strings.HasSuffix(out, ";") {
		t.Fatalf("unexpected index hint or trailing semicolon in:\n%s", out)
	}
}

func TestParseDuckDBJSONLineAndScript(t *testing.T) {
	cols, vals, err := parseDuckDBJSONLine([]byte(`{"type":31,"cnt":1234567890123,"exchange_name":"Binance","memo":null}`))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(cols, []string{"type", "cnt", "exchange_name", "memo"}) {
		t.Fatalf("cols = %v", cols)
	}
	if vals[0] != int64(31) || vals[1] != int64(1234567890123) || vals[2] != "Binance" || vals[3] != nil {
		t.Fatalf("vals = %#v", vals)
	}

	db := &RawDB{cfg: config.DBConfig{
		Host:               "127.0.0.1:3306",
		DB:                 "tron",
		User:               "root",
		Password:           "p@ss'word",
		TxArchiveDir:       "/data/tracker/archive/transactions",
		DuckDBExtensionDir: "/data/tracker/duckdb_extensions",
	}}
	script, err := db.buildDuckDBScript("SELECT COUNT(*) FROM transactions_251130", map[string]models.TxArchiveDay{
		"251130": {TxDate: "251130", ParquetPath: "/data/tracker/archive/transactions/2025/transactions_251130.parquet"},
	}, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"SET memory_limit = '2GB';",
		"SET allow_community_extensions = false;",
		"LOAD mysql;",
		"AS _mysql_db (TYPE MYSQL, READ_ONLY);",
		"USE _mysql_db;",
		"SET allowed_directories = [",
		"SET enable_external_access = false;",
		"CREATE TEMP VIEW transactions_251130 AS SELECT * FROM read_parquet('/data/tracker/archive/transactions/2025/transactions_251130.parquet');",
	} {
		if !strings.Contains(script, want) {
			t.Fatalf("script missing %q:\n%s", want, script)
		}
	}
	if sanitized := sanitizeDuckDBErr("err password=p@ss'word here", "p@ss'word"); strings.Contains(sanitized, "p@ss") {
		t.Fatalf("password leaked: %s", sanitized)
	}
}
