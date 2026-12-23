package ekgorm_test

import (
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"gorm.io/driver/postgres"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"github.com/panyam/eventkit"
	"github.com/panyam/eventkit/conformance"
	ekgorm "github.com/panyam/eventkit/gorm"
)

// PGEnv is the variable holding a Postgres DSN. make testpg sets it.
const PGEnv = "EVENTKIT_TEST_PG_DSN"

var tableSeq atomic.Int64

// databases returns SQLite always, and Postgres when PGEnv is set.
func databases(t *testing.T) map[string]func(*testing.T) *gorm.DB {
	out := map[string]func(*testing.T) *gorm.DB{"sqlite": openSQLite}
	if dsn := os.Getenv(PGEnv); dsn != "" {
		out["postgres"] = func(t *testing.T) *gorm.DB {
			db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
			if err != nil {
				t.Fatal(err)
			}
			// Appends to one stream wait on its row lock, each holding a
			// connection. Cap the pool below the server's 100.
			sqlDB, _ := db.DB()
			sqlDB.SetMaxOpenConns(20)
			t.Cleanup(func() { _ = sqlDB.Close() })
			return db
		}
	}
	return out
}

// openSQLite opens a private in-memory database on one connection, since
// SQLite serializes writers.
func openSQLite(t *testing.T) *gorm.DB {
	db, err := gorm.Open(sqlite.Open("file::memory:"), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, _ := db.DB()
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = sqlDB.Close() })
	return db
}

// newLog gives each subtest its own table, so Postgres runs share one
// database without seeing each other's rows.
func newLog(open func(*testing.T) *gorm.DB) conformance.NewLogFunc {
	return func(t *testing.T, rules eventkit.Rules) eventkit.Log[string] {
		db := open(t)
		table := fmt.Sprintf("eventkit_log_test_%d_%d", os.Getpid(), tableSeq.Add(1))
		l, err := ekgorm.NewLog(db, ekgorm.LogOptions[string]{Table: table, Rules: rules, PollInterval: 10 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Migrator().DropTable(table, table+"_streams") })
		return l
	}
}

func TestLog(t *testing.T) {
	for name, open := range databases(t) {
		t.Run(name, func(t *testing.T) {
			conformance.RunLog(t, newLog(open), conformance.LogOptions{})
		})
	}
}

func TestSweeperRemovesExpiredRows(t *testing.T) {
	db := openSQLite(t)
	l, err := ekgorm.NewLog(db, ekgorm.LogOptions[string]{TTL: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	keep, err := ekgorm.NewLog(db, ekgorm.LogOptions[string]{Table: "kept"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	var minted string
	for _, lg := range []*ekgorm.Log[string]{l, keep} {
		resp, err := lg.Append(ctx, eventkit.AppendRequest[string]{Stream: "s", Value: "v"})
		if err != nil {
			t.Fatal(err)
		}
		if lg == l {
			minted = resp.Cursor
		}
	}
	time.Sleep(5 * time.Millisecond)
	n, err := ekgorm.NewSweeper(db, ekgorm.SweeperOptions{}).SweepOnce(ctx)
	if err != nil || n != 1 {
		t.Fatalf("SweepOnce = %d, %v; want 1", n, err)
	}
	if got, _ := l.Latest(ctx, eventkit.LatestRequest{Stream: "s"}); got.Cursor != "" {
		t.Fatalf("expired row survived: Latest = %q", got.Cursor)
	}
	if got, _ := l.Read(ctx, eventkit.ReadRequest{Stream: "s", From: minted}); !got.Truncated {
		t.Fatal("Read from a swept cursor isn't Truncated")
	}
	if n, _ := ekgorm.NewSweeper(db, ekgorm.SweeperOptions{Table: "kept"}).SweepOnce(ctx); n != 0 {
		t.Fatalf("swept %d rows with no TTL", n)
	}
}
