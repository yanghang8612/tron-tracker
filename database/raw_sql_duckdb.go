package database

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"tron-tracker/config"
	"tron-tracker/database/models"
)

type sqlTokenKind int

const (
	tokWord sqlTokenKind = iota
	tokBacktick
	tokQuoted
	tokPunct
	tokSpace
	tokComment
	tokOther
)

type sqlToken struct {
	kind sqlTokenKind
	raw  string
	val  string
}

func isSQLWordStart(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || b == '_' || b == '$'
}

func isSQLWordCont(b byte) bool {
	return isSQLWordStart(b) || (b >= '0' && b <= '9')
}

func scanSQLTokens(s string) []sqlToken {
	var tokens []sqlToken
	i := 0
	n := len(s)
	for i < n {
		c := s[i]
		if unicode.IsSpace(rune(c)) {
			start := i
			for i < n && unicode.IsSpace(rune(s[i])) {
				i++
			}
			tokens = append(tokens, sqlToken{kind: tokSpace, raw: s[start:i]})
			continue
		}
		if c == '-' && i+1 < n && s[i+1] == '-' {
			start := i
			i += 2
			for i < n && s[i] != '\n' {
				i++
			}
			tokens = append(tokens, sqlToken{kind: tokComment, raw: s[start:i]})
			continue
		}
		if c == '#' {
			start := i
			i++
			for i < n && s[i] != '\n' {
				i++
			}
			tokens = append(tokens, sqlToken{kind: tokComment, raw: s[start:i]})
			continue
		}
		if c == '/' && i+1 < n && s[i+1] == '*' {
			start := i
			i += 2
			for i+1 < n && !(s[i] == '*' && s[i+1] == '/') {
				i++
			}
			if i+1 < n {
				i += 2
			} else {
				i = n
			}
			tokens = append(tokens, sqlToken{kind: tokComment, raw: s[start:i]})
			continue
		}
		if c == '\'' || c == '"' {
			quote := c
			start := i
			i++
			for i < n {
				if s[i] == '\\' && i+1 < n {
					i += 2
					continue
				}
				if s[i] == quote {
					if i+1 < n && s[i+1] == quote {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			tokens = append(tokens, sqlToken{kind: tokQuoted, raw: s[start:i]})
			continue
		}
		if c == '`' {
			start := i
			i++
			var b strings.Builder
			for i < n {
				if s[i] == '`' {
					if i+1 < n && s[i+1] == '`' {
						b.WriteByte('`')
						i += 2
						continue
					}
					i++
					break
				}
				b.WriteByte(s[i])
				i++
			}
			tokens = append(tokens, sqlToken{kind: tokBacktick, raw: s[start:i], val: b.String()})
			continue
		}
		if isSQLWordStart(c) {
			start := i
			i++
			for i < n && isSQLWordCont(s[i]) {
				i++
			}
			w := s[start:i]
			tokens = append(tokens, sqlToken{kind: tokWord, raw: w, val: w})
			continue
		}
		if strings.ContainsRune("(),;.", rune(c)) {
			tokens = append(tokens, sqlToken{kind: tokPunct, raw: s[i : i+1], val: s[i : i+1]})
			i++
			continue
		}
		tokens = append(tokens, sqlToken{kind: tokOther, raw: s[i : i+1], val: s[i : i+1]})
		i++
	}
	return tokens
}

func nonTriviaTokens(tokens []sqlToken) []sqlToken {
	out := make([]sqlToken, 0, len(tokens))
	for _, tok := range tokens {
		if tok.kind == tokSpace || tok.kind == tokComment {
			continue
		}
		out = append(out, tok)
	}
	return out
}

func parseTxTableDate(ident string) (string, bool) {
	lower := strings.ToLower(ident)
	if !strings.HasPrefix(lower, txPrefix) {
		return "", false
	}
	suffix := lower[len(txPrefix):]
	if len(suffix) != 6 {
		return "", false
	}
	if _, err := time.Parse("060102", suffix); err != nil {
		return "", false
	}
	return suffix, true
}

// extractTxTableDates returns sorted unique YYMMDD suffixes from unquoted or
// backtick-quoted transactions_YYMMDD table references.
func extractTxTableDates(query string) []string {
	tokens := scanSQLTokens(query)
	seen := make(map[string]bool)
	for _, tok := range tokens {
		if tok.kind != tokWord && tok.kind != tokBacktick {
			continue
		}
		if d, ok := parseTxTableDate(tok.val); ok {
			seen[d] = true
		}
	}
	if len(seen) == 0 {
		return nil
	}
	dates := make([]string, 0, len(seen))
	for d := range seen {
		dates = append(dates, d)
	}
	sort.Strings(dates)
	return dates
}

var forbiddenDuckDBTokens = map[string]bool{
	"read_csv":         true,
	"read_csv_auto":    true,
	"read_parquet":     true,
	"read_json":        true,
	"read_json_auto":   true,
	"read_ndjson":      true,
	"read_ndjson_auto": true,
	"read_text":        true,
	"read_blob":        true,
	"parquet_scan":     true,
	"parquet_metadata": true,
	"parquet_schema":   true,
	"glob":             true,
	"sniff_csv":        true,
	"attach":           true,
	"detach":           true,
	"copy":             true,
	"export":           true,
	"import":           true,
	"install":          true,
	"load":             true,
	"pragma":           true,
	"call":             true,
	"set":              true,
	"reset":            true,
	"create":           true,
	"drop":             true,
	"alter":            true,
	"insert":           true,
	"update":           true,
	"delete":           true,
	"replace":          true,
	"truncate":         true,
	"grant":            true,
	"outfile":          true,
	"dumpfile":         true,
}

func validateDuckDBUserSQL(query string) error {
	tokens := nonTriviaTokens(scanSQLTokens(query))
	if len(tokens) == 0 {
		return errors.New("sql is empty")
	}
	first := strings.ToLower(tokens[0].val)
	switch first {
	case "select", "with", "describe", "desc", "explain":
	default:
		return fmt.Errorf("statement %q is not supported on archived tables", first)
	}
	for _, tok := range tokens {
		if tok.kind != tokWord && tok.kind != tokBacktick {
			continue
		}
		lower := strings.ToLower(tok.val)
		if forbiddenDuckDBTokens[lower] {
			return fmt.Errorf("disallowed SQL keyword/function %q for archived query", tok.val)
		}
	}
	return nil
}

// queryNeedsMySQLAttach reports whether query references any table outside
// archivedTables and declared CTEs (e.g., chargers, exchanges, from_stats_*,
// or non-archived hot transactions_* tables).
func queryNeedsMySQLAttach(query string, archivedTables map[string]bool) bool {
	tokens := nonTriviaTokens(scanSQLTokens(query))
	ctes := extractCTENames(tokens)
	archivedLower := make(map[string]bool, len(archivedTables))
	for k, v := range archivedTables {
		if v {
			archivedLower[strings.ToLower(k)] = true
		}
	}

	inFromClause := false
	fromDepth := 0
	depth := 0
	expectTable := false
	parenHasSelect := []bool{true}

	for i := 0; i < len(tokens); i++ {
		tok := tokens[i]
		if tok.kind == tokPunct && tok.raw == "(" {
			depth++
			if depth >= len(parenHasSelect) {
				parenHasSelect = append(parenHasSelect, false)
			} else {
				parenHasSelect[depth] = false
			}
			expectTable = false
			continue
		}
		if tok.kind == tokPunct && tok.raw == ")" {
			if inFromClause && depth == fromDepth {
				inFromClause = false
			}
			if depth > 0 {
				depth--
			}
			expectTable = false
			continue
		}

		if expectTable {
			expectTable = false
			if tok.kind == tokWord || tok.kind == tokBacktick {
				nameLower := strings.ToLower(tok.val)
				if nameLower == "lateral" {
					expectTable = true
					continue
				}
				// Qualified schema.table always resolves via MySQL attach.
				if i+1 < len(tokens) && tokens[i+1].kind == tokPunct && tokens[i+1].raw == "." {
					return true
				}
				if !ctes[nameLower] && !archivedLower[nameLower] {
					return true
				}
			}
			continue
		}

		if tok.kind == tokWord {
			upper := strings.ToUpper(tok.val)
			switch upper {
			case "SELECT":
				if depth < len(parenHasSelect) {
					parenHasSelect[depth] = true
				}
			case "FROM":
				if depth < len(parenHasSelect) && !parenHasSelect[depth] {
					// Ignore scalar TRIM(... FROM ...) / EXTRACT(... FROM ...) / SUBSTRING(... FROM ...).
					continue
				}
				inFromClause = true
				fromDepth = depth
				expectTable = true
				continue
			case "JOIN":
				inFromClause = true
				fromDepth = depth
				expectTable = true
				continue
			case "WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "UNION", "INTERSECT", "EXCEPT", "WINDOW", "QUALIFY", "ON", "USING":
				if depth <= fromDepth {
					inFromClause = false
				}
			}
		}

		if inFromClause && depth == fromDepth && tok.kind == tokPunct && tok.raw == "," {
			expectTable = true
		}
	}
	return false
}

func extractCTENames(tokens []sqlToken) map[string]bool {
	ctes := make(map[string]bool)
	if len(tokens) == 0 || tokens[0].kind != tokWord || !strings.EqualFold(tokens[0].val, "WITH") {
		return ctes
	}
	i := 1
	if i < len(tokens) && tokens[i].kind == tokWord && strings.EqualFold(tokens[i].val, "RECURSIVE") {
		i++
	}
	depth := 0
	expectName := true
	for ; i < len(tokens); i++ {
		tok := tokens[i]
		if depth == 0 {
			if expectName {
				if tok.kind == tokWord || tok.kind == tokBacktick {
					ctes[strings.ToLower(tok.val)] = true
					expectName = false
				}
				continue
			}
			if tok.kind == tokWord && (strings.EqualFold(tok.val, "SELECT") || strings.EqualFold(tok.val, "VALUES")) {
				break
			}
		}
		if tok.kind == tokPunct && tok.raw == "(" {
			depth++
			continue
		}
		if tok.kind == tokPunct && tok.raw == ")" {
			if depth > 0 {
				depth--
				if depth == 0 {
					// Next comma at depth 0 introduces another CTE.
					if i+1 < len(tokens) && tokens[i+1].kind == tokPunct && tokens[i+1].raw == "," {
						expectName = true
						i++
						continue
					}
					break
				}
			}
		}
	}
	return ctes
}

// normalizeMySQLForDuckDB adapts common MySQL SELECT idioms (backticks, FORCE/USE/IGNORE INDEX
// hints, CAST AS UNSIGNED/SIGNED/CHAR, DECIMAL(>38, s)) into DuckDB-compatible SQL while
// leaving string literals and comments untouched.
func normalizeMySQLForDuckDB(query string) string {
	tokens := scanSQLTokens(query)
	// Trim trailing semicolons / whitespace outside quotes.
	for len(tokens) > 0 {
		last := tokens[len(tokens)-1]
		if last.kind == tokSpace || last.kind == tokComment || (last.kind == tokPunct && last.raw == ";") {
			tokens = tokens[:len(tokens)-1]
			continue
		}
		break
	}

	nextSignificant := func(idx int) int {
		for j := idx + 1; j < len(tokens); j++ {
			if tokens[j].kind != tokSpace && tokens[j].kind != tokComment {
				return j
			}
		}
		return -1
	}

	var b strings.Builder
	for i := 0; i < len(tokens); i++ {
		tok := tokens[i]
		if tok.kind == tokBacktick {
			b.WriteByte('"')
			b.WriteString(strings.ReplaceAll(tok.val, `"`, `""`))
			b.WriteByte('"')
			continue
		}
		if tok.kind == tokWord {
			upper := strings.ToUpper(tok.val)

			// Strip FORCE/USE/IGNORE [FOR JOIN|ORDER BY|GROUP BY] INDEX/KEY (...)
			if upper == "FORCE" || upper == "USE" || upper == "IGNORE" {
				if j := nextSignificant(i); j >= 0 && tokens[j].kind == tokWord {
					w2 := strings.ToUpper(tokens[j].val)
					k := j
					isHint := false
					if w2 == "INDEX" || w2 == "KEY" {
						isHint = true
					} else if w2 == "FOR" {
						// FOR JOIN / ORDER BY / GROUP BY then INDEX/KEY
						if j2 := nextSignificant(j); j2 >= 0 {
							idxWord := j2
							if strings.EqualFold(tokens[j2].val, "ORDER") || strings.EqualFold(tokens[j2].val, "GROUP") {
								if j3 := nextSignificant(j2); j3 >= 0 && strings.EqualFold(tokens[j3].val, "BY") {
									idxWord = nextSignificant(j3)
								}
							} else {
								idxWord = nextSignificant(j2)
							}
							if idxWord >= 0 && tokens[idxWord].kind == tokWord &&
								(strings.EqualFold(tokens[idxWord].val, "INDEX") || strings.EqualFold(tokens[idxWord].val, "KEY")) {
								k = idxWord
								isHint = true
							}
						}
					}
					if isHint {
						if lp := nextSignificant(k); lp >= 0 && tokens[lp].kind == tokPunct && tokens[lp].raw == "(" {
							depth := 0
							endIdx := lp
							for p := lp; p < len(tokens); p++ {
								if tokens[p].kind == tokPunct && tokens[p].raw == "(" {
									depth++
								} else if tokens[p].kind == tokPunct && tokens[p].raw == ")" {
									depth--
									if depth == 0 {
										endIdx = p
										break
									}
								}
							}
							if depth == 0 {
								i = endIdx
								continue
							}
						}
					}
				}
			}

			// Normalize CAST(... AS UNSIGNED|SIGNED|CHAR|DECIMAL(65,0))
			if upper == "AS" {
				if j := nextSignificant(i); j >= 0 && tokens[j].kind == tokWord {
					target := strings.ToUpper(tokens[j].val)
					switch target {
					case "UNSIGNED":
						b.WriteString("AS UBIGINT")
						i = j
						// Optional INTEGER after UNSIGNED
						if j2 := nextSignificant(j); j2 >= 0 && tokens[j2].kind == tokWord &&
							(strings.EqualFold(tokens[j2].val, "INT") || strings.EqualFold(tokens[j2].val, "INTEGER")) {
							i = j2
						}
						continue
					case "SIGNED":
						b.WriteString("AS BIGINT")
						i = j
						if j2 := nextSignificant(j); j2 >= 0 && tokens[j2].kind == tokWord &&
							(strings.EqualFold(tokens[j2].val, "INT") || strings.EqualFold(tokens[j2].val, "INTEGER")) {
							i = j2
						}
						continue
					case "CHAR":
						b.WriteString("AS VARCHAR")
						i = j
						// Strip optional (N) length modifier
						if lp := nextSignificant(j); lp >= 0 && tokens[lp].kind == tokPunct && tokens[lp].raw == "(" {
							depth := 0
							for p := lp; p < len(tokens); p++ {
								if tokens[p].kind == tokPunct && tokens[p].raw == "(" {
									depth++
								} else if tokens[p].kind == tokPunct && tokens[p].raw == ")" {
									depth--
									if depth == 0 {
										i = p
										break
									}
								}
							}
						}
						continue
					case "DECIMAL", "NUMERIC":
						if lp := nextSignificant(j); lp >= 0 && tokens[lp].kind == tokPunct && tokens[lp].raw == "(" {
							if pIdx := nextSignificant(lp); pIdx >= 0 {
								// Extract full number in case tokOther tokenized digits one by one.
								numEnd := pIdx
								var pStr strings.Builder
								for numEnd < len(tokens) && (tokens[numEnd].kind == tokOther || tokens[numEnd].kind == tokWord) &&
									tokens[numEnd].raw != "," && tokens[numEnd].raw != ")" {
									pStr.WriteString(tokens[numEnd].raw)
									numEnd++
								}
								if prec, err := strconv.Atoi(pStr.String()); err == nil && prec > 38 {
									b.WriteString("AS DECIMAL(38")
									i = numEnd - 1
									continue
								}
							}
						}
					}
				}
			}
		}
		b.WriteString(tok.raw)
	}
	return strings.TrimSpace(b.String())
}

func quoteDuckDBString(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func buildMySQLAttachConnStr(cfg config.DBConfig) string {
	host, port, err := net.SplitHostPort(cfg.Host)
	if err != nil {
		host = cfg.Host
		port = "3306"
	}
	if host == "" {
		host = "127.0.0.1"
	}
	if port == "" {
		port = "3306"
	}
	parts := []string{
		"host=" + host,
		"port=" + port,
		"user=" + cfg.User,
		"database=" + cfg.DB,
	}
	if cfg.Password != "" {
		parts = append(parts, "password="+cfg.Password)
	}
	return strings.Join(parts, " ")
}

func parseDuckDBJSONLine(line []byte) ([]string, []interface{}, error) {
	dec := json.NewDecoder(bytes.NewReader(line))
	dec.UseNumber()

	tok, err := dec.Token()
	if err != nil {
		return nil, nil, err
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return nil, nil, fmt.Errorf("expected JSON object from duckdb, got %v", tok)
	}

	var (
		cols []string
		vals []interface{}
	)
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil, nil, err
		}
		key, ok := keyTok.(string)
		if !ok {
			return nil, nil, fmt.Errorf("expected JSON key string, got %T", keyTok)
		}
		var rawVal interface{}
		if err := dec.Decode(&rawVal); err != nil {
			return nil, nil, err
		}
		cols = append(cols, key)
		vals = append(vals, coerceDuckDBValue(rawVal))
	}
	if _, err := dec.Token(); err != nil { // closing '}'
		return nil, nil, err
	}
	return cols, vals, nil
}

func coerceDuckDBValue(v interface{}) interface{} {
	n, ok := v.(json.Number)
	if !ok {
		return v
	}
	s := n.String()
	if !strings.ContainsAny(s, ".eE") {
		if iv, err := strconv.ParseInt(s, 10, 64); err == nil {
			return iv
		}
		if uv, err := strconv.ParseUint(s, 10, 64); err == nil {
			return uv
		}
		return s
	}
	if fv, err := strconv.ParseFloat(s, 64); err == nil {
		return fv
	}
	return s
}

func sanitizeDuckDBErr(msg, password string) string {
	msg = strings.TrimSpace(msg)
	if password != "" {
		msg = strings.ReplaceAll(msg, password, "***")
	}
	return msg
}

func (db *RawDB) lookupTxTableStates(ctx context.Context, dates []string) (inMySQL map[string]bool, archived map[string]models.TxArchiveDay, err error) {
	inMySQL = make(map[string]bool, len(dates))
	archived = make(map[string]models.TxArchiveDay)
	if len(dates) == 0 {
		return inMySQL, archived, nil
	}

	tableNames := make([]string, len(dates))
	for i, d := range dates {
		tableNames[i] = txPrefix + d
	}
	var existing []string
	if err := db.db.WithContext(ctx).Raw(
		"SELECT table_name FROM information_schema.tables "+
			"WHERE table_schema = DATABASE() AND table_type = 'BASE TABLE' AND table_name IN ?",
		tableNames,
	).Scan(&existing).Error; err != nil {
		return nil, nil, err
	}
	for _, tbl := range existing {
		inMySQL[strings.TrimPrefix(tbl, txPrefix)] = true
	}

	var missing []string
	for _, d := range dates {
		if !inMySQL[d] {
			missing = append(missing, d)
		}
	}
	if len(missing) == 0 {
		return inMySQL, archived, nil
	}

	var rows []models.TxArchiveDay
	if err := db.db.WithContext(ctx).Where("tx_date IN ?", missing).Find(&rows).Error; err != nil {
		return nil, nil, err
	}
	for _, r := range rows {
		if _, statErr := os.Stat(r.ParquetPath); statErr == nil {
			archived[r.TxDate] = r
		}
	}
	return inMySQL, archived, nil
}

func (db *RawDB) buildDuckDBScript(query string, archived map[string]models.TxArchiveDay, needsMySQL bool) (string, error) {
	var b strings.Builder
	b.WriteString("SET memory_limit = '2GB';\n")
	b.WriteString("SET threads = 4;\n")
	b.WriteString("SET allow_community_extensions = false;\n")
	b.WriteString("SET autoinstall_known_extensions = false;\n")
	b.WriteString("SET autoload_known_extensions = false;\n")

	if needsMySQL {
		if db.cfg.DuckDBExtensionDir != "" {
			b.WriteString("SET extension_directory = ")
			b.WriteString(quoteDuckDBString(db.cfg.DuckDBExtensionDir))
			b.WriteString(";\n")
		}
		b.WriteString("LOAD mysql;\n")
		b.WriteString("ATTACH ")
		b.WriteString(quoteDuckDBString(buildMySQLAttachConnStr(db.cfg)))
		b.WriteString(" AS _mysql_db (TYPE MYSQL, READ_ONLY);\n")
		b.WriteString("USE _mysql_db;\n")
	}

	dirSet := make(map[string]bool)
	if db.cfg.TxArchiveDir != "" {
		if abs, err := filepath.Abs(db.cfg.TxArchiveDir); err == nil {
			dirSet[abs] = true
		}
	}
	dates := make([]string, 0, len(archived))
	for d, rec := range archived {
		dates = append(dates, d)
		if abs, err := filepath.Abs(filepath.Dir(rec.ParquetPath)); err == nil {
			dirSet[abs] = true
		}
	}
	sort.Strings(dates)

	dirs := make([]string, 0, len(dirSet))
	for d := range dirSet {
		dirs = append(dirs, quoteDuckDBString(d))
	}
	sort.Strings(dirs)
	b.WriteString("SET allowed_directories = [")
	b.WriteString(strings.Join(dirs, ", "))
	b.WriteString("];\n")
	b.WriteString("SET enable_external_access = false;\n")

	for _, d := range dates {
		rec := archived[d]
		b.WriteString("CREATE TEMP VIEW ")
		b.WriteString(txPrefix + d)
		b.WriteString(" AS SELECT * FROM read_parquet(")
		b.WriteString(quoteDuckDBString(rec.ParquetPath))
		b.WriteString(");\n")
	}

	b.WriteString(query)
	b.WriteString(";\n")
	return b.String(), nil
}

func (db *RawDB) rawSQLQueryDuckDB(ctx context.Context, query string, limit int, archived map[string]models.TxArchiveDay) (cols []string, rows [][]interface{}, truncated bool, err error) {
	rows = make([][]interface{}, 0)
	if err := validateDuckDBUserSQL(query); err != nil {
		return nil, rows, false, err
	}

	archivedTables := make(map[string]bool, len(archived))
	for d := range archived {
		archivedTables[txPrefix+d] = true
	}
	needsMySQL := queryNeedsMySQLAttach(query, archivedTables)
	normalized := normalizeMySQLForDuckDB(query)

	script, err := db.buildDuckDBScript(normalized, archived, needsMySQL)
	if err != nil {
		return nil, rows, false, err
	}

	duckdbBin := db.cfg.DuckDBBin
	if duckdbBin == "" {
		duckdbBin = "duckdb"
	}

	cols, rows, truncated, err = runDuckDBJSONLines(ctx, duckdbBin, script, limit, db.cfg.Password)
	if err != nil {
		return cols, rows, truncated, err
	}

	// Preserve MySQL's column metadata on zero-row SELECT/WITH results.
	if len(rows) == 0 && len(cols) == 0 {
		firstWord := ""
		if toks := nonTriviaTokens(scanSQLTokens(normalized)); len(toks) > 0 {
			firstWord = strings.ToUpper(toks[0].val)
		}
		if firstWord == "SELECT" || firstWord == "WITH" {
			descScript, descErr := db.buildDuckDBScript("DESCRIBE "+normalized, archived, needsMySQL)
			if descErr == nil {
				_, descRows, _, dErr := runDuckDBJSONLines(ctx, duckdbBin, descScript, 1000, db.cfg.Password)
				if dErr == nil {
					for _, dr := range descRows {
						if len(dr) > 0 {
							if cname, ok := dr[0].(string); ok {
								cols = append(cols, cname)
							}
						}
					}
				}
			}
		}
	}
	return cols, rows, truncated, nil
}

func runDuckDBJSONLines(ctx context.Context, duckdbBin, script string, limit int, redactSecret string) (cols []string, rows [][]interface{}, truncated bool, err error) {
	rows = make([][]interface{}, 0)
	childCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	cmd := exec.CommandContext(childCtx, duckdbBin, "-jsonlines", ":memory:")
	cmd.Stdin = strings.NewReader(script)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, rows, false, err
	}
	var stderrBuf bytes.Buffer
	cmd.Stderr = &stderrBuf

	if err := cmd.Start(); err != nil {
		return nil, rows, false, fmt.Errorf("start duckdb: %w", err)
	}

	reader := bufio.NewReaderSize(stdout, 64*1024)
	for {
		line, readErr := reader.ReadBytes('\n')
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) > 0 {
			if limit > 0 && len(rows) >= limit {
				truncated = true
				cancel()
				break
			}
			lineCols, vals, parseErr := parseDuckDBJSONLine(trimmed)
			if parseErr != nil {
				cancel()
				_ = cmd.Wait()
				return cols, rows, false, parseErr
			}
			if len(cols) == 0 {
				cols = lineCols
			}
			rows = append(rows, vals)
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			cancel()
			_ = cmd.Wait()
			return cols, rows, truncated, readErr
		}
	}

	waitErr := cmd.Wait()
	if truncated {
		return cols, rows, true, nil
	}
	if waitErr != nil {
		if ctx.Err() != nil {
			return cols, rows, false, ctx.Err()
		}
		errMsg := sanitizeDuckDBErr(stderrBuf.String(), redactSecret)
		if errMsg == "" {
			errMsg = waitErr.Error()
		}
		return cols, rows, false, fmt.Errorf("duckdb query failed: %s", errMsg)
	}
	return cols, rows, false, nil
}
