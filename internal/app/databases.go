package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"

	"github.com/duckdb/duckdb-go/v2"
	"github.com/fingon/overturetunkki/internal/worker"
)

const databaseScratchPattern = "duckdb-*"

// databasePool shares one DuckDB instance between builds, so that its external
// file cache serves footers and other source ranges already downloaded.
type databasePool struct {
	extensionDirectory string
	assetCAFile        string
	// settings are instance-wide totals over all workers.
	settings worker.RuntimeSettings

	mu      sync.Mutex
	current *databaseInstance
	closed  bool
}

type databaseInstance struct {
	database         *sql.DB
	scratchDirectory string
	users            int
	retired          bool
}

type databaseLease struct {
	connection *sql.Conn
	pool       *databasePool
	instance   *databaseInstance
}

func (pool *databasePool) acquire(ctx context.Context) (*databaseLease, error) {
	pool.mu.Lock()
	if pool.closed {
		pool.mu.Unlock()
		return nil, errors.New("acquire DuckDB connection: pool is closed")
	}
	if pool.current == nil {
		instance, err := pool.open(ctx)
		if err != nil {
			pool.mu.Unlock()
			return nil, err
		}
		pool.current = instance
	}
	instance := pool.current
	instance.users++
	pool.mu.Unlock()
	connection, err := instance.database.Conn(ctx)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("get DuckDB connection: %w", err), pool.release(instance))
	}
	return &databaseLease{connection: connection, pool: pool, instance: instance}, nil
}

func (pool *databasePool) open(ctx context.Context) (instance *databaseInstance, err error) {
	settings := pool.settings
	if err := os.MkdirAll(settings.ScratchDirectory, 0o750); err != nil {
		return nil, fmt.Errorf("create scratch root: %w", err)
	}
	settings.ScratchDirectory, err = os.MkdirTemp(settings.ScratchDirectory, databaseScratchPattern)
	if err != nil {
		return nil, fmt.Errorf("create DuckDB scratch directory: %w", err)
	}
	instance = &databaseInstance{scratchDirectory: settings.ScratchDirectory}
	defer func() {
		if err != nil {
			err = errors.Join(err, instance.close())
			instance = nil
		}
	}()
	instance.database, err = sql.Open("duckdb", "")
	if err != nil {
		return instance, fmt.Errorf("open DuckDB: %w", err)
	}
	// A fresh connection per build drops temporary tables left by canceled queries.
	instance.database.SetMaxIdleConns(0)
	connection, err := instance.database.Conn(ctx)
	if err != nil {
		return instance, fmt.Errorf("get DuckDB setup connection: %w", err)
	}
	defer func() { err = errors.Join(err, connection.Close()) }()
	if err := configureTileConnectionDirectory(ctx, connection, pool.extensionDirectory); err != nil {
		return instance, err
	}
	if pool.assetCAFile != "" {
		if _, err := connection.ExecContext(ctx, "SET GLOBAL ca_cert_file = ?", pool.assetCAFile); err != nil {
			return instance, fmt.Errorf("set asset CA file: %w", err)
		}
		if _, err := connection.ExecContext(ctx, "SET GLOBAL enable_server_cert_verification = true"); err != nil {
			return instance, fmt.Errorf("enable asset certificate verification: %w", err)
		}
	}
	if err := worker.ApplyRuntimeSettings(ctx, connection, settings); err != nil {
		return instance, err
	}
	slog.Debug("DuckDB instance opened", "scratch_directory", settings.ScratchDirectory)
	return instance, nil
}

func (instance *databaseInstance) close() error {
	var err error
	if instance.database != nil {
		err = instance.database.Close()
	}
	return errors.Join(err, os.RemoveAll(instance.scratchDirectory))
}

func (pool *databasePool) release(instance *databaseInstance) error {
	pool.mu.Lock()
	instance.users--
	unused := instance.retired && instance.users == 0
	pool.mu.Unlock()
	if !unused {
		return nil
	}
	if err := instance.close(); err != nil {
		return fmt.Errorf("close retired DuckDB instance: %w", err)
	}
	return nil
}

// retire detaches instance from new builds and closes it after its last user.
func (pool *databasePool) retire(instance *databaseInstance) error {
	pool.mu.Lock()
	if instance == nil || instance.retired {
		pool.mu.Unlock()
		return nil
	}
	instance.retired = true
	if pool.current == instance {
		pool.current = nil
	}
	instance.users++
	pool.mu.Unlock()
	return pool.release(instance)
}

// rotate makes subsequent builds use a new instance with empty caches.
func (pool *databasePool) rotate() error {
	pool.mu.Lock()
	current := pool.current
	pool.mu.Unlock()
	return pool.retire(current)
}

func (pool *databasePool) Close() error {
	pool.mu.Lock()
	pool.closed = true
	pool.mu.Unlock()
	return pool.rotate()
}

// finish releases the connection. DuckDB refuses further work after fatal and
// internal errors, so those retire the whole instance.
func (lease *databaseLease) finish(cause error) error {
	var retireErr error
	if duckdbErr, ok := errors.AsType[*duckdb.Error](cause); ok && (duckdbErr.Type == duckdb.ErrorTypeFatal || duckdbErr.Type == duckdb.ErrorTypeInternal) {
		slog.Error("replacing failed DuckDB instance", "error", cause)
		retireErr = lease.pool.retire(lease.instance)
	}
	return errors.Join(lease.connection.Close(), retireErr, lease.pool.release(lease.instance))
}
