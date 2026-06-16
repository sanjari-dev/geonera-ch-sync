package pgclient

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/sanjari-dev/geonera-ch-sync/internal/config"
)

// StateRow is one CONFIRMED state from ingestion.states joined with instrument name.
type StateRow struct {
	Instrument string    // lowercase, e.g. "eurusd"
	Timestamp  time.Time // UTC — top-of-hour for TICK, midnight for CANDLE
	JobType    string    // "TICK" or "CANDLE"
	IsHoliday  bool
	UpdatedAt  time.Time // UTC — used as sync cursor
}

// Client wraps a read-only PostgreSQL connection pool.
type Client struct{ pool *pgxpool.Pool }

func New(ctx context.Context, cfg *config.Config) (*Client, error) {
	pool, err := pgxpool.New(ctx, cfg.PG.DSN)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return &Client{pool: pool}, nil
}

func (c *Client) Close() { c.pool.Close() }

// FetchConfirmedAfter returns up to limit CONFIRMED states with updated_at > cursor,
// ordered oldest-first so the cursor advances monotonically.
func (c *Client) FetchConfirmedAfter(ctx context.Context, cursor time.Time, limit int) ([]StateRow, error) {
	rows, err := c.pool.Query(ctx, `
		SELECT i.name, s.timestamp, s.job_type, s.is_holiday, s.updated_at
		FROM   ingestion.states   s
		JOIN   master.instruments i ON i.id = s.instrument_id
		WHERE  s.status     = 'CONFIRMED'
		  AND  s.is_deleted = false
		  AND  s.updated_at > $1
		ORDER  BY s.updated_at ASC, s.id ASC
		LIMIT  $2`,
		cursor, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []StateRow
	for rows.Next() {
		var r StateRow
		if err := rows.Scan(&r.Instrument, &r.Timestamp, &r.JobType, &r.IsHoliday, &r.UpdatedAt); err != nil {
			return nil, err
		}
		result = append(result, r)
	}
	return result, rows.Err()
}
