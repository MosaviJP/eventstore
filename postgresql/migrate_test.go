package postgresql

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	embeddedpostgres "github.com/fergusstrange/embedded-postgres"
	"github.com/jmoiron/sqlx"
	"github.com/lib/pq"
)

// 启动 DDL 的集成测试（mosavi-rn#2319）。用 embedded-postgres 起一个临时库，
// 不依赖外部数据库；-short 时跳过。

const migrateTestPort = 54329

func startTestPostgres(t *testing.T) string {
	t.Helper()
	if testing.Short() {
		t.Skip("embedded postgres: skipped in -short mode")
	}
	dir := t.TempDir()
	pg := embeddedpostgres.NewDatabase(embeddedpostgres.DefaultConfig().
		Version(embeddedpostgres.PostgresVersion("16.9.0")).
		Port(migrateTestPort).
		RuntimePath(dir + "/runtime").
		DataPath(dir + "/data").
		Logger(nil).
		StartTimeout(60 * time.Second))
	if err := pg.Start(); err != nil {
		t.Fatalf("start embedded postgres: %v", err)
	}
	t.Cleanup(func() { _ = pg.Stop() })
	return fmt.Sprintf("postgres://postgres:postgres@localhost:%d/postgres?sslmode=disable", migrateTestPort)
}

// prodLikeURL 与生产 DATABASE_URL 一样带短 lock_timeout / statement_timeout。
func prodLikeURL(base string) string {
	return base + "&options=" + strings.ReplaceAll("-c lock_timeout=2000 -c statement_timeout=12000", " ", "%20")
}

func newBackend(t *testing.T, url string) *PostgresBackend {
	t.Helper()
	b := &PostgresBackend{DatabaseURL: url}
	t.Cleanup(func() {
		if b.DB != nil {
			b.DB.Close()
		}
	})
	return b
}

func allSteps() []schemaStep {
	steps := eventSchemaSteps()
	steps = append(steps, disappearingSchemaSteps(groupMgmtSchema())...)
	return append(steps, groupCurrentMembersSteps(groupMgmtSchema())...)
}

func assertAllPresent(t *testing.T, db *sqlx.DB) {
	t.Helper()
	for _, s := range allSteps() {
		ok, err := s.present(context.Background(), db)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			t.Errorf("%s: not present after Init", s.name)
		}
	}
}

// holdLock 在独立连接上开事务执行 stmt 并保持，返回释放函数。
func holdLock(t *testing.T, url, stmt string) (release func()) {
	t.Helper()
	db, err := sqlx.Connect("postgres", url)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(stmt); err != nil {
		t.Fatal(err)
	}
	done := false
	release = func() {
		if done {
			return
		}
		done = true
		_ = tx.Rollback()
		db.Close()
	}
	t.Cleanup(release)
	return release
}

func TestSchemaInit(t *testing.T) {
	base := startTestPostgres(t)
	url := prodLikeURL(base)

	t.Run("fresh DB creates everything and functions work", func(t *testing.T) {
		b := newBackend(t, url)
		if err := b.Init(); err != nil {
			t.Fatalf("Init on fresh DB: %v", err)
		}
		assertAllPresent(t, b.DB)

		// 函数体与原实现一致：tagvalues 生成列 / k、p 标签提取可用。
		var tv []string
		var k, p string
		if err := b.DB.QueryRow(`SELECT tags_to_tagvalues('[["e","x"],["p","pk1"],["kk","no"]]'::jsonb)::text[]`).Scan(pq.Array(&tv)); err != nil {
			t.Fatal(err)
		}
		if strings.Join(tv, ",") != "x,pk1" {
			t.Fatalf("tags_to_tagvalues = %v", tv)
		}
		if err := b.DB.QueryRow(`SELECT extract_k_tag_value('[["k","1"],["p","pk1"]]'::jsonb), extract_p_tag_value('[["k","1"],["p","pk1"]]'::jsonb)`).Scan(&k, &p); err != nil {
			t.Fatal(err)
		}
		if k != "1" || p != "pk1" {
			t.Fatalf("extract k=%q p=%q", k, p)
		}
	})

	t.Run("existing schema: no DDL, no table lock needed", func(t *testing.T) {
		// 生产条件：event 上有长读事务（AccessShareLock）。
		release := holdLock(t, base, `SELECT count(*) FROM event`)
		defer release()

		// 前提确认：旧实现会执行的 ALTER TABLE 在此条件下确实拿不到锁。
		probe, err := sqlx.Connect("postgres", url)
		if err != nil {
			t.Fatal(err)
		}
		_, err = probe.Exec(`SET lock_timeout = 300; ALTER TABLE event ADD COLUMN IF NOT EXISTS ktag text`)
		probe.Close()
		var pqErr *pq.Error
		if !errors.As(err, &pqErr) || pqErr.Code != "55P03" {
			t.Fatalf("precondition: expected lock_not_available from old-style ALTER, got %v", err)
		}

		b := newBackend(t, url)
		start := time.Now()
		if err := b.Init(); err != nil {
			t.Fatalf("Init with concurrent reader: %v", err)
		}
		if d := time.Since(start); d > 1500*time.Millisecond {
			t.Fatalf("Init took %s; expected no lock wait", d)
		}
		for _, steps := range [][]schemaStep{eventSchemaSteps(), disappearingSchemaSteps(groupMgmtSchema()), groupCurrentMembersSteps(groupMgmtSchema())} {
			applied, err := b.ensureSchemaSteps(context.Background(), "recheck", steps)
			if err != nil {
				t.Fatal(err)
			}
			if len(applied) != 0 {
				t.Fatalf("expected no DDL on existing schema, applied %v", applied)
			}
		}
	})

	t.Run("missing index is created after lock is released (retry)", func(t *testing.T) {
		admin, err := sqlx.Connect("postgres", base)
		if err != nil {
			t.Fatal(err)
		}
		defer admin.Close()
		if _, err := admin.Exec(`DROP INDEX kindidx`); err != nil {
			t.Fatal(err)
		}
		// 未提交的写事务（RowExclusiveLock）与 CREATE INDEX 的 ShareLock 冲突。
		release := holdLock(t, base, `INSERT INTO event (id,pubkey,created_at,kind,tags,content,sig) VALUES ('id-retry','pk',1,1,'[]','c','s')`)
		go func() { time.Sleep(1500 * time.Millisecond); release() }()

		t.Setenv(envInitLockTimeoutMS, "300")
		t.Setenv(envInitDDLAttempts, "6")
		b := newBackend(t, url)
		if err := b.Init(); err != nil {
			t.Fatalf("Init should succeed after retries: %v", err)
		}
		assertAllPresent(t, b.DB)
	})

	t.Run("missing column with lock never released fails loudly", func(t *testing.T) {
		admin, err := sqlx.Connect("postgres", base)
		if err != nil {
			t.Fatal(err)
		}
		defer admin.Close()
		// ptag 上的部分索引会随列一起被删。
		if _, err := admin.Exec(`ALTER TABLE event DROP COLUMN ptag`); err != nil {
			t.Fatal(err)
		}
		release := holdLock(t, base, `SELECT count(*) FROM event`)
		defer release()

		t.Setenv(envInitLockTimeoutMS, "200")
		t.Setenv(envInitDDLAttempts, "2")
		b := newBackend(t, url)
		err = b.Init()
		if err == nil {
			t.Fatal("Init must fail when a required migration cannot be applied")
		}
		if !strings.Contains(err.Error(), "column event.ptag") || !strings.Contains(err.Error(), "gave up after 2 attempts") {
			t.Fatalf("unexpected error: %v", err)
		}
		release()

		// 锁释放后再启动即可补齐列与依赖它的索引。
		b2 := newBackend(t, url)
		if err := b2.Init(); err != nil {
			t.Fatalf("Init after release: %v", err)
		}
		assertAllPresent(t, b2.DB)
	})

	t.Run("changed function body is replaced", func(t *testing.T) {
		admin, err := sqlx.Connect("postgres", base)
		if err != nil {
			t.Fatal(err)
		}
		defer admin.Close()
		if _, err := admin.Exec(`CREATE OR REPLACE FUNCTION extract_p_tag_value(jsonb) RETURNS text AS 'SELECT NULL::text;' LANGUAGE SQL IMMUTABLE RETURNS NULL ON NULL INPUT`); err != nil {
			t.Fatal(err)
		}
		b := newBackend(t, url)
		if err := b.Init(); err != nil {
			t.Fatal(err)
		}
		var p string
		if err := b.DB.QueryRow(`SELECT extract_p_tag_value('[["p","pk9"]]'::jsonb)`).Scan(&p); err != nil {
			t.Fatal(err)
		}
		if p != "pk9" {
			t.Fatalf("function not restored, got %q", p)
		}
	})

	t.Run("concurrent starts on fresh schema do not conflict", func(t *testing.T) {
		t.Setenv("GROUP_MGMT_SCHEMA", "concurrent_test")
		reset()
		defer reset()
		errs := make(chan error, 4)
		for i := 0; i < 4; i++ {
			go func() {
				b := &PostgresBackend{DatabaseURL: url}
				err := b.Init()
				if b.DB != nil {
					b.DB.Close()
				}
				errs <- err
			}()
		}
		for i := 0; i < 4; i++ {
			if err := <-errs; err != nil {
				t.Fatalf("concurrent Init: %v", err)
			}
		}
	})
}

func TestLoadInitDDLConfig(t *testing.T) {
	t.Setenv(envInitLockTimeoutMS, "")
	t.Setenv(envInitStatementTimeoutMS, "")
	t.Setenv(envInitDDLAttempts, "")
	c := loadInitDDLConfig()
	if c.lockTimeout != 5*time.Second || c.statementTimeout != 60*time.Second || c.attempts != 6 {
		t.Fatalf("defaults: %+v", c)
	}

	t.Setenv(envInitLockTimeoutMS, "30000")
	t.Setenv(envInitStatementTimeoutMS, "1000")
	t.Setenv(envInitDDLAttempts, "abc")
	c = loadInitDDLConfig()
	if c.lockTimeout != 30*time.Second || c.statementTimeout != 40*time.Second || c.attempts != 6 {
		t.Fatalf("statement_timeout must exceed lock_timeout, invalid attempts falls back: %+v", c)
	}
}
