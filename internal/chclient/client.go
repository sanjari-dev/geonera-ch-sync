// Package chclient communicates with ClickHouse via the HTTP API (port 8123).
// No native-protocol driver is needed — the service only sends SQL strings and
// reads simple scalar or JSON results.
package chclient

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/sanjari-dev/geonera-ch-sync/internal/config"
)

// Client sends SQL to ClickHouse over HTTP.
type Client struct {
	base string // "http://host:8123"
	db   string
	user string
	pass string
	http *http.Client
}

func New(cfg *config.Config) *Client {
	return &Client{
		base: "http://" + cfg.CH.Addr,
		db:   cfg.CH.Database,
		user: cfg.CH.Username,
		pass: cfg.CH.Password,
		// Long timeout: INSERT … SELECT FROM s3() fetches Parquet and bulk-inserts.
		http: &http.Client{Timeout: 30 * time.Minute},
	}
}

// Init creates the sync_cursor table if it does not yet exist.
// This table persists the PG updated_at watermark across service restarts.
func (c *Client) Init(ctx context.Context) error {
	return c.Exec(ctx, fmt.Sprintf(`
		CREATE TABLE IF NOT EXISTS %s.sync_cursor
		(
		    name    String,
		    value   DateTime64(3, 'UTC') DEFAULT '1970-01-01 00:00:00.000',
		    updated DateTime64(3, 'UTC') DEFAULT now64(3)
		)
		ENGINE = ReplacingMergeTree(updated)
		ORDER BY (name)`, c.db))
}

// Exec runs a write statement (INSERT, DELETE, CREATE, ALTER) and discards output.
func (c *Client) Exec(ctx context.Context, sql string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		c.base+"/?database="+c.db, strings.NewReader(sql))
	if err != nil {
		return err
	}
	c.auth(req)
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("clickhouse: %s", strings.TrimSpace(string(b)))
	}
	return nil
}

// QueryRow runs a SELECT and returns the first column of the first row as a string.
// Returns ("", nil) when the result set is empty.
func (c *Client) QueryRow(ctx context.Context, sql string) (string, error) {
	u := c.base + "/?database=" + c.db + "&query=" + url.QueryEscape(sql)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return "", err
	}
	c.auth(req)
	resp, err := c.http.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", fmt.Errorf("clickhouse: %s", strings.TrimSpace(string(b)))
	}
	b, _ := io.ReadAll(resp.Body)
	return strings.TrimSpace(string(b)), nil
}

// TickStatusRow is one entry from geonera.ticks_status.
type TickStatusRow struct {
	HourTimestamp time.Time
	LastUpdated   time.Time
}

// QueryTickStatus returns the loaded status for a single (instrument, hourTS) pair.
// Returns (zero TickStatusRow, false, nil) if the entry does not exist.
func (c *Client) QueryTickStatus(ctx context.Context, instrument string, hourTS time.Time) (TickStatusRow, bool, error) {
	sql := fmt.Sprintf(
		`SELECT hour_timestamp, last_updated FROM %s.ticks_status FINAL
		 WHERE instrument = '%s' AND hour_timestamp = '%s'
		 LIMIT 1 FORMAT JSONEachRow`,
		c.db,
		instrument,
		hourTS.UTC().Format("2006-01-02 15:04:05"),
	)
	rows, err := c.queryJSON(ctx, sql)
	if err != nil || len(rows) == 0 {
		return TickStatusRow{}, false, err
	}
	r := rows[0]
	return TickStatusRow{
		HourTimestamp: parseDateTime(r["hour_timestamp"]),
		LastUpdated:   parseDateTime(r["last_updated"]),
	}, true, nil
}

// CandleStatusRow is one entry from geonera.candles_status.
type CandleStatusRow struct {
	DayTimestamp time.Time
	Version      time.Time
}

// QueryCandleStatus returns the loaded status for a single (instrument, dayTS) pair
// using 'm1' as the representative timeframe.
// Returns (zero CandleStatusRow, false, nil) if the entry does not exist.
func (c *Client) QueryCandleStatus(ctx context.Context, instrument string, dayTS time.Time) (CandleStatusRow, bool, error) {
	sql := fmt.Sprintf(
		`SELECT day_timestamp, version FROM %s.candles_status FINAL
		 WHERE instrument = '%s' AND timeframe = 'm1' AND day_timestamp = '%s'
		 LIMIT 1 FORMAT JSONEachRow`,
		c.db,
		instrument,
		dayTS.UTC().Format("2006-01-02 00:00:00"),
	)
	rows, err := c.queryJSON(ctx, sql)
	if err != nil || len(rows) == 0 {
		return CandleStatusRow{}, false, err
	}
	r := rows[0]
	return CandleStatusRow{
		DayTimestamp: parseDateTime(r["day_timestamp"]),
		Version:      parseDateTime(r["version"]),
	}, true, nil
}

// ReadCursor returns the last processed PG updated_at stored under name.
// Returns Unix epoch when the cursor has not been written yet.
func (c *Client) ReadCursor(ctx context.Context, name string) (time.Time, error) {
	val, err := c.QueryRow(ctx, fmt.Sprintf(
		`SELECT max(value) FROM %s.sync_cursor FINAL WHERE name = '%s' FORMAT TabSeparated`,
		c.db, name,
	))
	if err != nil || val == "" || strings.HasPrefix(val, "1970-01-01") {
		return time.Unix(0, 0).UTC(), err
	}
	t := parseDateTime(val)
	if t.IsZero() {
		return time.Unix(0, 0).UTC(), nil
	}
	return t, nil
}

// WriteCursor persists cursor t under name into geonera.sync_cursor.
func (c *Client) WriteCursor(ctx context.Context, name string, t time.Time) error {
	return c.Exec(ctx, fmt.Sprintf(
		`INSERT INTO %s.sync_cursor (name, value, updated) VALUES ('%s', '%s', now64(3))`,
		c.db, name, t.UTC().Format("2006-01-02 15:04:05.000"),
	))
}

// queryJSON runs a SELECT … FORMAT JSONEachRow and returns all rows as maps.
func (c *Client) queryJSON(ctx context.Context, sql string) ([]map[string]string, error) {
	u := c.base + "/?database=" + c.db + "&query=" + url.QueryEscape(sql)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	c.auth(req)
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("clickhouse: %s", strings.TrimSpace(string(b)))
	}

	var result []map[string]string
	dec := json.NewDecoder(resp.Body)
	for dec.More() {
		var row map[string]json.RawMessage
		if err := dec.Decode(&row); err != nil {
			break
		}
		m := make(map[string]string, len(row))
		for k, v := range row {
			s := strings.Trim(string(v), `"`)
			m[k] = s
		}
		result = append(result, m)
	}
	return result, nil
}

func (c *Client) auth(req *http.Request) {
	if c.user != "" {
		req.SetBasicAuth(c.user, c.pass)
	}
}

// parseDateTime parses ClickHouse DateTime / DateTime64 TabSeparated or JSON strings.
// Tries several common formats; returns zero time on failure.
func parseDateTime(s string) time.Time {
	s = strings.TrimSpace(s)
	for _, layout := range []string{
		"2006-01-02 15:04:05.000",
		"2006-01-02 15:04:05",
		"2006-01-02",
	} {
		if t, err := time.ParseInLocation(layout, s, time.UTC); err == nil {
			return t
		}
	}
	return time.Time{}
}
