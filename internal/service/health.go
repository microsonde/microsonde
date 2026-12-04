package service

import (
	"context"
	"database/sql"
	"errors"
	"sync/atomic"
)

type Health struct {
	db        *sql.DB
	isRunning atomic.Bool
}

var ErrServiceNotRunning = errors.New("service not running")

func NewHealth(db *sql.DB) *Health {
	return &Health{
		db: db,
	}
}

func (h *Health) Live() error {
	return nil
}

func (h *Health) Ready(ctx context.Context) error {
	if !h.isRunning.Load() {
		return ErrServiceNotRunning
	}

	if err := h.db.PingContext(ctx); err != nil {
		return err
	}

	return nil
}

func (h *Health) Toggle(isRunning bool) {
	h.isRunning.Store(isRunning)
}
