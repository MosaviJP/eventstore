package postgresql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/lib/pq"
)

// 启动时的建表 / 补列 / 建索引（schema init）。
//
// 背景（MosaviOrg/mosavi-rn#2319）：原实现每次启动都把整段 DDL 当作一条多语句
// 执行，其中 `ALTER TABLE event ADD COLUMN IF NOT EXISTS ...` 即使列已存在，也要先
// 拿 event 表的 ACCESS EXCLUSIVE 锁；`CREATE INDEX IF NOT EXISTS` 也要先拿 SHARE 锁。
// 生产 event 表上读写不断，DATABASE_URL 里的 lock_timeout=2s 内几乎拿不到锁，
// 新任务启动即失败；排队中的 ACCESS EXCLUSIVE 请求还会在等待期间挡住其他查询。
//
// 现做法：
//  1. 先只读系统目录（pg_proc / pg_class / pg_attribute / pg_namespace）逐项确认，
//     不碰 event 表的锁。全部已就绪时一条 DDL 都不执行。
//  2. 只对缺失的项执行 DDL：每项一个事务，SET LOCAL lock_timeout / statement_timeout
//     （可用环境变量调整），并用 advisory lock 串行化多实例；拿到锁后再确认一次。
//     拿不到锁（55P03）或死锁（40P01）按退避重试，次数用尽则返回错误让启动失败，
//     绝不静默跳过需要的迁移。
//  3. 新库（测试 / 本地）上所有项都缺，按原顺序全部创建，结果与原实现相同。

const (
	envInitLockTimeoutMS      = "RELAY_DB_INIT_LOCK_TIMEOUT_MS"
	envInitStatementTimeoutMS = "RELAY_DB_INIT_STATEMENT_TIMEOUT_MS"
	envInitDDLAttempts        = "RELAY_DB_INIT_DDL_ATTEMPTS"

	defaultInitLockTimeoutMS      = 5000
	defaultInitStatementTimeoutMS = 60000
	defaultInitDDLAttempts        = 6

	// schemaInitAdvisoryKey 串行化多个实例同时启动时的 DDL（任意固定值，"evstinit"）。
	schemaInitAdvisoryKey int64 = 0x65767374696e6974

	maxInitBackoff = 8 * time.Second
)

// SQL 函数体。DDL 与目录比对共用同一份文本，保证「建出来的」与「检查的」一致。
const (
	fnTagsToTagvaluesBody = `SELECT array_agg(t->>1) FROM (SELECT jsonb_array_elements($1) AS t)s WHERE length(t->>0) = 1;`
	fnExtractKTagBody     = `SELECT t->>1 FROM (SELECT jsonb_array_elements($1) AS t) s WHERE t->>0 = 'k' LIMIT 1;`
	fnExtractPTagBody     = `SELECT t->>1 FROM (SELECT jsonb_array_elements($1) AS t) s WHERE t->>0 = 'p' LIMIT 1;`
)

// schemaStep 是一个可独立确认、独立执行的 schema 对象。
type schemaStep struct {
	name        string // 日志用
	presentSQL  string // 返回 bool：对象已处于期望状态
	presentArgs []any
	ddl         string
}

type queryRower interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func (s schemaStep) present(ctx context.Context, q queryRower) (bool, error) {
	var ok bool
	if err := q.QueryRowContext(ctx, s.presentSQL, s.presentArgs...).Scan(&ok); err != nil {
		return false, fmt.Errorf("check %s: %w", s.name, err)
	}
	return ok, nil
}

func sqlLiteral(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

// 函数：存在且函数体 / 返回类型 / IMMUTABLE / STRICT / 语言都与期望一致才算就绪，
// 否则执行 CREATE OR REPLACE（与原实现「每次覆盖」的结果一致）。
func functionStep(name, rettype, body string) schemaStep {
	return schemaStep{
		name: "function " + name + "(jsonb)",
		presentSQL: `SELECT EXISTS (
  SELECT 1 FROM pg_proc p
  WHERE p.oid = to_regprocedure($1)
    AND p.prosrc = $2
    AND p.prorettype = to_regtype($3)
    AND p.provolatile = 'i'
    AND p.proisstrict
    AND p.prolang = (SELECT oid FROM pg_language WHERE lanname = 'sql'))`,
		presentArgs: []any{name + "(jsonb)", body, rettype},
		ddl: fmt.Sprintf(`CREATE OR REPLACE FUNCTION %s(jsonb) RETURNS %s
	AS %s
	LANGUAGE SQL
	IMMUTABLE
	RETURNS NULL ON NULL INPUT`, name, rettype, sqlLiteral(body)),
	}
}

// 未限定 schema 的 event 表按 search_path 解析，与 DDL 本身的解析方式一致。
func eventColumnStep(col, typ string) schemaStep {
	return schemaStep{
		name: "column event." + col,
		presentSQL: `SELECT EXISTS (
  SELECT 1 FROM pg_attribute
  WHERE attrelid = to_regclass('event') AND attname = $1 AND NOT attisdropped)`,
		presentArgs: []any{col},
		ddl:         fmt.Sprintf(`ALTER TABLE event ADD COLUMN IF NOT EXISTS %s %s`, col, typ),
	}
}

// 索引名在表所在的 schema 内判重（与 CREATE INDEX IF NOT EXISTS 的判定一致）。
func eventIndexStep(index, ddl string) schemaStep {
	return schemaStep{
		name: "index " + index,
		presentSQL: `SELECT EXISTS (
  SELECT 1 FROM pg_class c
  WHERE c.relname = $1
    AND c.relnamespace = (SELECT relnamespace FROM pg_class WHERE oid = to_regclass('event')))`,
		presentArgs: []any{index},
		ddl:         ddl,
	}
}

func namespaceStep(schema string) schemaStep {
	return schemaStep{
		name:        "schema " + schema,
		presentSQL:  `SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)`,
		presentArgs: []any{schema},
		ddl:         fmt.Sprintf(`CREATE SCHEMA IF NOT EXISTS %s`, schema),
	}
}

func qualifiedRelStep(kind, schema, rel, ddl string) schemaStep {
	return schemaStep{
		name: kind + " " + schema + "." + rel,
		presentSQL: `SELECT EXISTS (
  SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
  WHERE n.nspname = $1 AND c.relname = $2)`,
		presentArgs: []any{schema, rel},
		ddl:         ddl,
	}
}

// eventSchemaSteps 对应原 Init 里的整段 DDL，顺序不变。
func eventSchemaSteps() []schemaStep {
	return []schemaStep{
		functionStep("tags_to_tagvalues", "text[]", fnTagsToTagvaluesBody),
		// 专门用于 kind=1059 事件的标签提取函数
		functionStep("extract_k_tag_value", "text", fnExtractKTagBody),
		functionStep("extract_p_tag_value", "text", fnExtractPTagBody),
		{
			name:       "table event",
			presentSQL: `SELECT to_regclass('event') IS NOT NULL`,
			ddl: `CREATE TABLE IF NOT EXISTS event (
  id text NOT NULL,
  pubkey text NOT NULL,
  created_at integer NOT NULL,
  kind integer NOT NULL,
  tags jsonb NOT NULL,
  content text NOT NULL,
  sig text NOT NULL,
  expiration_at bigint,
  ktag text,
  ptag text,

  tagvalues text[] GENERATED ALWAYS AS (tags_to_tagvalues(tags)) STORED
)`,
		},
		// 添加新列（如果不存在的话）
		eventColumnStep("ktag", "text"),
		eventColumnStep("ptag", "text"),
		eventIndexStep("ididx", `CREATE UNIQUE INDEX IF NOT EXISTS ididx ON event USING btree (id text_pattern_ops)`),
		eventIndexStep("pubkeyprefix", `CREATE INDEX IF NOT EXISTS pubkeyprefix ON event USING btree (pubkey text_pattern_ops)`),
		eventIndexStep("timeidx", `CREATE INDEX IF NOT EXISTS timeidx ON event (created_at DESC)`),
		eventIndexStep("kindidx", `CREATE INDEX IF NOT EXISTS kindidx ON event (kind)`),
		eventIndexStep("kindtimeidx", `CREATE INDEX IF NOT EXISTS kindtimeidx ON event(kind,created_at DESC)`),
		eventIndexStep("arbitrarytagvalues", `CREATE INDEX IF NOT EXISTS arbitrarytagvalues ON event USING gin (tagvalues)`),
		eventIndexStep("event_kind1059_ktag_created_idx", `CREATE INDEX IF NOT EXISTS event_kind1059_ktag_created_idx
ON event (ktag, created_at DESC)
WHERE kind = 1059 AND ktag IS NOT NULL`),
		eventIndexStep("event_kind1059_ptag_created_idx", `CREATE INDEX IF NOT EXISTS event_kind1059_ptag_created_idx
ON event (ptag, created_at DESC)
WHERE kind = 1059 AND ptag IS NOT NULL`),
		eventIndexStep("event_kind1059_ktag_ptag_created_idx", `CREATE INDEX IF NOT EXISTS event_kind1059_ktag_ptag_created_idx
ON event (ktag, ptag, created_at DESC)
WHERE kind = 1059 AND ktag IS NOT NULL AND ptag IS NOT NULL`),
	}
}

// disappearingSchemaSteps 对应原 EnsureDisappearingSchema 的 DDL。
func disappearingSchemaSteps(schema string) []schemaStep {
	return []schemaStep{
		namespaceStep(schema),
		qualifiedRelStep("table", schema, "dismsg_messages", fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %[1]s.dismsg_messages (
		id int8 GENERATED BY DEFAULT AS IDENTITY( INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START 1 CACHE 1 NO CYCLE) NOT NULL,
		event_id varchar NOT NULL,
		ttl_seconds int8 NOT NULL,
		expiration timestamptz NOT NULL,
		created_at timestamptz NOT NULL,
		CONSTRAINT dismsg_messages_pkey PRIMARY KEY (id)
	)`, schema)),
		// 创建索引（与现有表结构一致）
		qualifiedRelStep("index", schema, "disappearingmessage_created_at", fmt.Sprintf(`CREATE INDEX IF NOT EXISTS disappearingmessage_created_at ON %[1]s.dismsg_messages USING btree (created_at)`, schema)),
		qualifiedRelStep("index", schema, "disappearingmessage_event_id", fmt.Sprintf(`CREATE INDEX IF NOT EXISTS disappearingmessage_event_id ON %[1]s.dismsg_messages USING btree (event_id)`, schema)),
		qualifiedRelStep("index", schema, "disappearingmessage_expiration", fmt.Sprintf(`CREATE INDEX IF NOT EXISTS disappearingmessage_expiration ON %[1]s.dismsg_messages USING btree (expiration)`, schema)),
		qualifiedRelStep("index", schema, "dismsg_messages_event_id_key", fmt.Sprintf(`CREATE UNIQUE INDEX IF NOT EXISTS dismsg_messages_event_id_key ON %[1]s.dismsg_messages USING btree (event_id)`, schema)),
	}
}

// groupCurrentMembersSteps 对应原 EnsureGroupCurrentMembers 的 DDL。
func groupCurrentMembersSteps(schema string) []schemaStep {
	return []schemaStep{
		namespaceStep(schema),
		qualifiedRelStep("table", schema, "group_current_members", fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %[1]s.group_current_members (
		id int8 GENERATED BY DEFAULT AS IDENTITY( INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 START 1 CACHE 1 NO CYCLE) NOT NULL,
		group_id varchar NOT NULL,
		member_pubkey varchar NOT NULL,
		updated_at timestamptz NOT NULL,
		created_at timestamptz NOT NULL,
		CONSTRAINT group_current_members_pkey PRIMARY KEY (id)
	)`, schema)),
		qualifiedRelStep("index", schema, "groupcurrentmember_group_id", fmt.Sprintf(`CREATE INDEX IF NOT EXISTS groupcurrentmember_group_id ON %[1]s.group_current_members USING btree (group_id)`, schema)),
		qualifiedRelStep("index", schema, "groupcurrentmember_group_id_member_pubkey", fmt.Sprintf(`CREATE UNIQUE INDEX IF NOT EXISTS groupcurrentmember_group_id_member_pubkey ON %[1]s.group_current_members USING btree (group_id, member_pubkey)`, schema)),
	}
}

type initDDLConfig struct {
	lockTimeout      time.Duration
	statementTimeout time.Duration
	attempts         int
}

func envPositiveInt(name string, def int) int {
	v := strings.TrimSpace(os.Getenv(name))
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		log.Printf("eventstore: schema init: ignoring invalid %s=%q, using %d", name, v, def)
		return def
	}
	return n
}

func loadInitDDLConfig() initDDLConfig {
	c := initDDLConfig{
		lockTimeout:      time.Duration(envPositiveInt(envInitLockTimeoutMS, defaultInitLockTimeoutMS)) * time.Millisecond,
		statementTimeout: time.Duration(envPositiveInt(envInitStatementTimeoutMS, defaultInitStatementTimeoutMS)) * time.Millisecond,
		attempts:         envPositiveInt(envInitDDLAttempts, defaultInitDDLAttempts),
	}
	// statement_timeout 也计入等锁时间；比 lock_timeout 短时 lock_timeout 形同虚设。
	if c.statementTimeout <= c.lockTimeout {
		c.statementTimeout = c.lockTimeout + 10*time.Second
	}
	return c
}

// isRetryableLockErr：拿不到锁 / 死锁可重试；其他错误（含 statement_timeout）不重试。
func isRetryableLockErr(err error) bool {
	var pqErr *pq.Error
	if errors.As(err, &pqErr) {
		return pqErr.Code == "55P03" || pqErr.Code == "40P01"
	}
	return false
}

// ensureSchemaSteps 先只读确认，只对缺失项执行 DDL。返回实际执行了 DDL 的项名。
func (b *PostgresBackend) ensureSchemaSteps(ctx context.Context, label string, steps []schemaStep) ([]string, error) {
	var missing []schemaStep
	for _, s := range steps {
		ok, err := s.present(ctx, b.DB)
		if err != nil {
			return nil, fmt.Errorf("schema init (%s): %w", label, err)
		}
		if !ok {
			missing = append(missing, s)
		}
	}
	if len(missing) == 0 {
		log.Printf("eventstore: schema init (%s): all %d objects present, no DDL needed", label, len(steps))
		return nil, nil
	}

	names := make([]string, len(missing))
	for i, s := range missing {
		names[i] = s.name
	}
	cfg := loadInitDDLConfig()
	log.Printf("eventstore: schema init (%s): %d of %d objects missing, applying DDL (lock_timeout=%s statement_timeout=%s attempts=%d): %s",
		label, len(missing), len(steps), cfg.lockTimeout, cfg.statementTimeout, cfg.attempts, strings.Join(names, ", "))

	var applied []string
	for _, s := range missing {
		did, err := b.applyStepWithRetry(ctx, label, s, cfg)
		if err != nil {
			return applied, err
		}
		if did {
			applied = append(applied, s.name)
		}
	}
	log.Printf("eventstore: schema init (%s): applied %d DDL step(s)", label, len(applied))
	return applied, nil
}

func (b *PostgresBackend) applyStepWithRetry(ctx context.Context, label string, s schemaStep, cfg initDDLConfig) (bool, error) {
	backoff := time.Second
	var lastErr error
	for attempt := 1; attempt <= cfg.attempts; attempt++ {
		did, err := b.applyStepOnce(ctx, s, cfg)
		if err == nil {
			if did {
				log.Printf("eventstore: schema init (%s): applied %s", label, s.name)
			} else {
				log.Printf("eventstore: schema init (%s): %s already present on re-check under lock, skipped", label, s.name)
			}
			return did, nil
		}
		lastErr = err
		if !isRetryableLockErr(err) {
			return false, fmt.Errorf("schema init (%s): %s: %w (if this is a statement timeout on a large table, create the object manually, e.g. CREATE INDEX CONCURRENTLY, or raise %s)",
				label, s.name, err, envInitStatementTimeoutMS)
		}
		if attempt == cfg.attempts {
			break
		}
		log.Printf("eventstore: schema init (%s): %s attempt %d/%d could not get lock: %v; retrying in %s",
			label, s.name, attempt, cfg.attempts, err, backoff)
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(backoff):
		}
		backoff *= 2
		if backoff > maxInitBackoff {
			backoff = maxInitBackoff
		}
	}
	return false, fmt.Errorf("schema init (%s): %s: gave up after %d attempts (raise %s / %s, or apply the DDL manually): %w",
		label, s.name, cfg.attempts, envInitLockTimeoutMS, envInitDDLAttempts, lastErr)
}

// applyStepOnce：单独事务内 SET LOCAL 超时（提交 / 回滚后自动还原，不污染连接池），
// 取 advisory lock 串行化多实例，再确认一次仍缺失才执行 DDL。
func (b *PostgresBackend) applyStepOnce(ctx context.Context, s schemaStep, cfg initDDLConfig) (bool, error) {
	tx, err := b.DB.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, fmt.Sprintf("SET LOCAL lock_timeout = %d", cfg.lockTimeout.Milliseconds())); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, fmt.Sprintf("SET LOCAL statement_timeout = %d", cfg.statementTimeout.Milliseconds())); err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, schemaInitAdvisoryKey); err != nil {
		return false, err
	}
	ok, err := s.present(ctx, tx)
	if err != nil {
		return false, err
	}
	if ok {
		return false, tx.Commit()
	}
	if _, err := tx.ExecContext(ctx, s.ddl); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}
