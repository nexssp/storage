package sqladapter

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/nexssp/kernel/xctx"
	"github.com/nexssp/kernel/xerr"
	_ "modernc.org/sqlite"

	"github.com/nexssp/storage"
)

func TestSQLiteDefaultBusyTimeout(t *testing.T) {
	backend := NewBackend("sqlite", "sqlite", "kv", "path")
	inst, err := backend.Open(map[string]string{"path": filepath.Join(t.TempDir(), "timeout.db")})
	if err != nil {
		t.Fatal(err)
	}
	defer inst.Close()

	sqlInst, ok := inst.(*instance)
	if !ok {
		t.Fatalf("opened instance has type %T, want *instance", inst)
	}
	sqlInst.db.SetMaxOpenConns(1)
	var timeout int
	if err := sqlInst.db.QueryRowContext(t.Context(), "PRAGMA busy_timeout").Scan(&timeout); err != nil {
		t.Fatal(err)
	}
	if timeout != 5000 {
		t.Fatalf("busy_timeout = %d, want 5000", timeout)
	}
}

func TestSQLiteWithoutTimeoutReturnsBusy(t *testing.T) {
	path := filepath.Join(t.TempDir(), "no-timeout.db")
	first, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	first.SetMaxOpenConns(1)
	second.SetMaxOpenConns(1)

	if _, err := first.ExecContext(t.Context(), "CREATE TABLE busy_test (value INTEGER)"); err != nil {
		t.Fatal(err)
	}
	tx, err := first.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(t.Context(), "INSERT INTO busy_test(value) VALUES (1)"); err != nil {
		t.Fatal(err)
	}
	_, err = second.ExecContext(t.Context(), "INSERT INTO busy_test(value) VALUES (2)")
	if err == nil || !strings.Contains(strings.ToLower(err.Error()), "locked") {
		t.Fatalf("write without a busy timeout error = %v, want SQLITE_BUSY", err)
	}
}

func TestSQLiteMemoryDSNRemainsInMemoryWithBusyTimeout(t *testing.T) {
	backend := NewBackend("sqlite", "sqlite", "kv", "path")
	inst, err := backend.Open(map[string]string{"path": ":memory:"})
	if err != nil {
		t.Fatal(err)
	}
	defer inst.Close()

	sqlInst, ok := inst.(*instance)
	if !ok {
		t.Fatalf("opened instance has type %T, want *instance", inst)
	}
	sqlInst.db.SetMaxOpenConns(1)
	var sequence int
	var name, filename string
	if err := sqlInst.db.QueryRowContext(t.Context(), "PRAGMA database_list").Scan(&sequence, &name, &filename); err != nil {
		t.Fatal(err)
	}
	if name != "main" || filename != "" {
		t.Fatalf("database_list = (%d, %q, %q), want in-memory main database", sequence, name, filename)
	}
	var timeout int
	if err := sqlInst.db.QueryRowContext(t.Context(), "PRAGMA busy_timeout").Scan(&timeout); err != nil {
		t.Fatal(err)
	}
	if timeout != 5000 {
		t.Fatalf("busy_timeout = %d, want 5000", timeout)
	}
}

func TestSQLiteDatabaseIdentityCanonicalizesPathsAndBusyTimeout(t *testing.T) {
	base := databaseIdentity("sqlite", "data/app.db")
	withDotPath := databaseIdentity("sqlite", "./data/../data/app.db?_pragma=busy_timeout(1500)")
	withTimeoutOption := databaseIdentity("sqlite", "data/app.db?_timeout=1500")
	if base != withDotPath || base != withTimeoutOption {
		t.Fatal("SQLite busy timeout options or relative path aliases changed database identity")
	}
}

func TestSQLiteMemoryDatabaseIdentitiesAreDistinct(t *testing.T) {
	first := databaseIdentity("sqlite", ":memory:")
	second := databaseIdentity("sqlite", ":memory:")
	if first == second {
		t.Fatal("separate :memory: opens must not share a transaction identity")
	}
}

func TestSQLiteFileMemoryDatabaseIdentitiesRespectSharedCache(t *testing.T) {
	first := databaseIdentity("sqlite", "file::memory:")
	second := databaseIdentity("sqlite", "file::memory:")
	if first == second {
		t.Fatal("separate file::memory: opens without shared cache must have distinct identities")
	}

	shared := databaseIdentity("sqlite", "file::memory:?cache=shared")
	sharedWithBusyTimeout := databaseIdentity("sqlite", "file::memory:?cache=shared&_pragma=busy_timeout(5000)")
	if shared != sharedWithBusyTimeout {
		t.Fatal("shared file::memory: opens must share identity regardless of busy timeout")
	}
}

func TestSQLBackendRejectsOptionsUnusedByKind(t *testing.T) {
	cases := []struct {
		name    string
		kind    storage.Kind
		options map[string]string
	}{
		{name: "blob ttl", kind: storage.KindBlob, options: map[string]string{"path": ":memory:", "ttl": "1m"}},
		{name: "blob tenant scope", kind: storage.KindBlob, options: map[string]string{"path": ":memory:", "tenant_scope": "tenant"}},
		{name: "invalid tenant scope", kind: storage.KindKV, options: map[string]string{"path": ":memory:", "tenant_scope": "caller"}},
		{name: "tx namespace", kind: storage.KindTx, options: map[string]string{"path": ":memory:", "namespace": "other"}},
		{name: "tx ttl", kind: storage.KindTx, options: map[string]string{"path": ":memory:", "ttl": "1m"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			backend := NewBackend("sqlite", "sqlite", tc.kind, "path")
			if _, err := backend.Open(tc.options); err == nil {
				t.Fatal("expected unused option to be rejected")
			}
		})
	}
}

func TestSQLiteGetRawJSONPreservesBytesAndGenericGet(t *testing.T) {
	backend := NewBackend("sqlite", "sqlite", storage.KindKV, "path")
	openedInstance, err := backend.Open(map[string]string{"path": filepath.Join(t.TempDir(), "raw-json.db")})
	if err != nil {
		t.Fatalf("open SQLite KV: %v", err)
	}
	t.Cleanup(func() {
		if err := openedInstance.Close(); err != nil {
			t.Errorf("close SQLite KV: %v", err)
		}
	})

	sqlInstance, ok := openedInstance.(*instance)
	if !ok {
		t.Fatalf("opened instance has type %T, want *instance", openedInstance)
	}
	_, err = sqlInstance.db.ExecContext(t.Context(), `CREATE TABLE nexss_storage_kv (
		namespace TEXT NOT NULL,
		key TEXT NOT NULL,
		value BLOB NOT NULL,
		expires_at BIGINT,
		PRIMARY KEY (namespace, key)
	)`)
	if err != nil {
		t.Fatalf("create KV schema: %v", err)
	}

	payload := json.RawMessage(`{"cost_micros":9007199254740993}`)
	if err := sqlInstance.Set(t.Context(), "state", payload, 0); err != nil {
		t.Fatalf("set JSON value: %v", err)
	}
	rawKV, err := storage.AssertRawJSONKV(openedInstance)
	if err != nil {
		t.Fatalf("assert RawJSONKV: %v", err)
	}
	raw, hit, err := rawKV.GetRawJSON(t.Context(), "state")
	if err != nil || !hit {
		t.Fatalf("GetRawJSON: hit=%t err=%v", hit, err)
	}
	if !bytes.Equal(raw, payload) {
		t.Fatalf("raw JSON = %s, want %s", raw, payload)
	}
	raw[0] = '['
	detached, hit, err := rawKV.GetRawJSON(t.Context(), "state")
	if err != nil || !hit || !bytes.Equal(detached, payload) {
		t.Fatalf("mutating returned bytes changed stored JSON: raw=%s hit=%t err=%v", detached, hit, err)
	}

	value, hit, err := sqlInstance.Get(t.Context(), "state")
	if err != nil || !hit {
		t.Fatalf("Get: hit=%t err=%v", hit, err)
	}
	if _, ok := value.(map[string]any); !ok {
		t.Fatalf("generic Get returned %T, want map[string]any", value)
	}

	_, hit, err = rawKV.GetRawJSON(t.Context(), "missing")
	if err != nil || hit {
		t.Fatalf("missing GetRawJSON: hit=%t err=%v, want miss", hit, err)
	}
	if err := sqlInstance.Set(t.Context(), "expired", payload, 0); err != nil {
		t.Fatalf("set value for expiry test: %v", err)
	}
	if _, err := sqlInstance.db.ExecContext(t.Context(), `UPDATE nexss_storage_kv SET expires_at = 1 WHERE namespace = ? AND key = ?`, sqlInstance.namespace, "expired"); err != nil {
		t.Fatalf("expire test value: %v", err)
	}
	_, hit, err = rawKV.GetRawJSON(t.Context(), "expired")
	if err != nil || hit {
		t.Fatalf("expired GetRawJSON: hit=%t err=%v, want miss", hit, err)
	}
}

func TestSQLiteGetRawJSONUsesTenantScope(t *testing.T) {
	backend := NewBackend("sqlite", "sqlite", storage.KindKV, "path")
	openedInstance, err := backend.Open(map[string]string{
		"path":         filepath.Join(t.TempDir(), "raw-json-tenant.db"),
		"tenant_scope": "tenant",
	})
	if err != nil {
		t.Fatalf("open tenant-scoped SQLite KV: %v", err)
	}
	t.Cleanup(func() {
		if err := openedInstance.Close(); err != nil {
			t.Errorf("close tenant-scoped SQLite KV: %v", err)
		}
	})
	sqlInstance, ok := openedInstance.(*instance)
	if !ok {
		t.Fatalf("opened instance has type %T, want *instance", openedInstance)
	}
	_, err = sqlInstance.db.ExecContext(t.Context(), `CREATE TABLE nexss_storage_kv (
		namespace TEXT NOT NULL,
		key TEXT NOT NULL,
		value BLOB NOT NULL,
		expires_at BIGINT,
		PRIMARY KEY (namespace, key)
	)`)
	if err != nil {
		t.Fatalf("create KV schema: %v", err)
	}
	rawKV, err := storage.AssertRawJSONKV(openedInstance)
	if err != nil {
		t.Fatalf("assert RawJSONKV: %v", err)
	}
	payload := json.RawMessage(`{"tenant":"a"}`)
	tenantA := xctx.WithTenantID(t.Context(), "tenant-a")
	tenantB := xctx.WithTenantID(t.Context(), "tenant-b")
	if err := sqlInstance.Set(tenantA, "state", payload, 0); err != nil {
		t.Fatalf("set tenant A state: %v", err)
	}
	got, hit, err := rawKV.GetRawJSON(tenantA, "state")
	if err != nil || !hit || !bytes.Equal(got, payload) {
		t.Fatalf("tenant A raw state: raw=%s hit=%t err=%v", got, hit, err)
	}
	if got, hit, err = rawKV.GetRawJSON(tenantB, "state"); err != nil || hit {
		t.Fatalf("tenant B read tenant A state: raw=%s hit=%t err=%v", got, hit, err)
	}
	if _, _, err := rawKV.GetRawJSON(t.Context(), "state"); err == nil {
		t.Fatal("GetRawJSON without tenant context succeeded")
	} else if appErr := xerr.From(err); appErr == nil || appErr.Kind != xerr.KindUnauthorized {
		t.Fatalf("missing-tenant error = %v, want %v", appErr, xerr.KindUnauthorized)
	}
}
