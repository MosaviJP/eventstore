package postgresql

import (
	"context"
	"os"
	"strconv"
	"time"

	"github.com/MosaviJP/eventstore"
	"github.com/jmoiron/sqlx"
	"github.com/jmoiron/sqlx/reflectx"
	_ "github.com/lib/pq"
)

const (
	queryLimit        = 100
	queryIDsLimit     = 500
	queryAuthorsLimit = 500
	queryKindsLimit   = 10
	queryTagsLimit    = 10
)

var _ eventstore.Store = (*PostgresBackend)(nil)

// SetDefaultLimits sets default query limits if not set
func (b *PostgresBackend) SetDefaultLimits() {
	if b.QueryLimit == 0 {
		b.QueryLimit = queryLimit
	}
	if b.QueryIDsLimit == 0 {
		b.QueryIDsLimit = queryIDsLimit
	}
	if b.QueryAuthorsLimit == 0 {
		b.QueryAuthorsLimit = queryAuthorsLimit
	}
	if b.QueryKindsLimit == 0 {
		b.QueryKindsLimit = queryKindsLimit
	}
	if b.QueryTagsLimit == 0 {
		b.QueryTagsLimit = queryTagsLimit
	}
}

// InitReadOnly initializes a read-only PostgresBackend (no DDL)
func (b *PostgresBackend) InitReadOnly() error {
	var err error
	var db *sqlx.DB
	if b.DB == nil {
		db, err = sqlx.Connect("postgres", b.DatabaseURL)
		if err != nil {
			return err
		}
		b.DB = db
	}
	// 连接池参数改为可配置，默认更保守，减少等待膨胀
	maxOpen := 40
	maxIdle := 20
	idleSec := 120
	if v := os.Getenv("RELAY_DB_MAX_OPEN_CONNS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			maxOpen = n
		}
	}
	if v := os.Getenv("RELAY_DB_MAX_IDLE_CONNS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			maxIdle = n
		}
	}
	if v := os.Getenv("RELAY_DB_CONN_MAX_IDLE_SECONDS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			idleSec = n
		}
	}
	b.DB.SetMaxOpenConns(maxOpen)
	b.DB.SetMaxIdleConns(maxIdle)
	b.DB.SetConnMaxIdleTime(time.Duration(idleSec) * time.Second)
	b.DB.Mapper = reflectx.NewMapperFunc("json", sqlx.NameMapper)
	b.SetDefaultLimits()
	return nil
}

func (b *PostgresBackend) Init() error {
	var err error
	var db *sqlx.DB

	if b.DB == nil {
		db, err = sqlx.Connect("postgres", b.DatabaseURL)
		if err != nil {
			return err
		}
		b.DB = db
	}
	// 连接池参数改为可配置，默认更保守
	maxOpen := 40
	maxIdle := 20
	idleSec := 120
	if v := os.Getenv("RELAY_DB_MAX_OPEN_CONNS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			maxOpen = n
		}
	}
	if v := os.Getenv("RELAY_DB_MAX_IDLE_CONNS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			maxIdle = n
		}
	}
	if v := os.Getenv("RELAY_DB_CONN_MAX_IDLE_SECONDS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			idleSec = n
		}
	}
	b.DB.SetMaxOpenConns(maxOpen)
	b.DB.SetMaxIdleConns(maxIdle)
	b.DB.SetConnMaxIdleTime(time.Duration(idleSec) * time.Second)

	b.DB.Mapper = reflectx.NewMapperFunc("json", sqlx.NameMapper)

	// 建表 / 补列 / 建索引：先读系统目录确认，只对缺失项执行 DDL（见 migrate.go）。
	// 原实现每次启动都执行整段 DDL，ALTER TABLE 即使列已存在也要拿 event 表的
	// ACCESS EXCLUSIVE 锁，大表上 lock_timeout 内拿不到导致启动失败（mosavi-rn#2319）。
	if _, err := b.ensureSchemaSteps(context.Background(), "event", eventSchemaSteps()); err != nil {
		return err
	}

	// Initialize disappearing messages schema
	err = b.EnsureDisappearingSchema()
	if err != nil {
		return err
	}

	if err := b.EnsureGroupCurrentMembers(); err != nil {
		return err
	}

	b.SetDefaultLimits()
	return nil
}
