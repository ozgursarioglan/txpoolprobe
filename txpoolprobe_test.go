package txpoolprobe_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ozgursarioglan/txpoolprobe"
)

// The tests need a PostgreSQL server: set TXPOOLPROBE_DSN to a connection
// string. Without it they are skipped, except under CI, where a missing
// database is a failure and not a quiet pass.
func newPool(t *testing.T, maxConns int32, opts ...txpoolprobe.Option) (*pgxpool.Pool, *txpoolprobe.Probe) {
	t.Helper()
	dsn := os.Getenv("TXPOOLPROBE_DSN")
	if dsn == "" {
		if os.Getenv("CI") != "" {
			t.Fatal("TXPOOLPROBE_DSN is not set")
		}
		t.Skip("TXPOOLPROBE_DSN is not set")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns, cfg.MinConns = maxConns, 0
	probe := txpoolprobe.New(opts...)
	probe.Install(cfg)
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool, probe
}

func queryOne(t *testing.T, q interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}) {
	t.Helper()
	var n int
	if err := q.QueryRow(context.Background(), "SELECT 1").Scan(&n); err != nil {
		t.Fatal(err)
	}
}

// begin starts a transaction that is rolled back when the test ends, also
// when it fails: pool.Close waits for every connection to come back.
func begin(t *testing.T, pool *pgxpool.Pool) pgx.Tx {
	t.Helper()
	tx, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	return tx
}

func wantHits(t *testing.T, probe *txpoolprobe.Probe, want int) []txpoolprobe.Hit {
	t.Helper()
	hits := probe.Hits()
	if len(hits) != want {
		t.Fatalf("got %d hit(s), want %d: %v", len(hits), want, hits)
	}
	return hits
}

func TestPoolQueryOutsideATransactionIsNoHit(t *testing.T) {
	pool, probe := newPool(t, 4)
	queryOne(t, pool)
	queryOne(t, pool)
	wantHits(t, probe, 0)
	if err := probe.Err(); err != nil {
		t.Fatalf("Err() = %v, want nil", err)
	}
}

func TestQueryOnTheTransactionIsNoHit(t *testing.T) {
	pool, probe := newPool(t, 4)
	ctx := context.Background()
	tx := begin(t, pool)
	queryOne(t, tx)
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	wantHits(t, probe, 0)
}

func TestPoolQueryInsideATransactionIsAHit(t *testing.T) {
	pool, probe := newPool(t, 4)
	// Begun here and not in the helper, so that this function is the only
	// frame of the held connection.
	tx, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })

	queryOne(t, pool)

	hit := wantHits(t, probe, 1)[0]
	if !hit.InTx {
		t.Error("InTx = false, want true")
	}
	const here = "TestPoolQueryInsideATransactionIsAHit"
	if len(hit.Wanted) == 0 || !strings.Contains(hit.Wanted[len(hit.Wanted)-1].Function, here) {
		t.Errorf("Wanted does not end in the test function: %v", hit.Wanted)
	}
	// queryOne is a helper, so it is the innermost frame of the request.
	if !strings.HasSuffix(hit.Wanted[0].Function, ".queryOne") {
		t.Errorf("Wanted[0] = %q, want the helper that ran the query", hit.Wanted[0].Function)
	}
	if len(hit.Held) != 1 || !strings.Contains(hit.Held[0].Function, here) {
		t.Errorf("Held is not the test function alone: %v", hit.Held)
	}
	for _, f := range append(hit.Wanted, hit.Held...) {
		if strings.Contains(f.Function, "jackc") || strings.HasPrefix(f.Function, "testing.") ||
			strings.HasPrefix(f.Function, "github.com/ozgursarioglan/txpoolprobe.") {
			t.Errorf("frame should have been left out: %s", f.Function)
		}
		if !strings.HasSuffix(f.File, "txpoolprobe_test.go") || f.Line <= 0 {
			t.Errorf("frame has no usable position: %+v", f)
		}
	}
	if hit.Held[0].Line >= hit.Wanted[len(hit.Wanted)-1].Line {
		t.Errorf("the transaction begins at line %d, after the request at line %d",
			hit.Held[0].Line, hit.Wanted[len(hit.Wanted)-1].Line)
	}

	text := hit.String()
	if !strings.Contains(text, "queryOne txpoolprobe_test.go:") ||
		!strings.Contains(text, "; holds a transaction begun at txpoolprobe_test."+here+" txpoolprobe_test.go:") {
		t.Errorf("String() = %q", text)
	}
	// Err prints the same hit with one frame per line.
	err = probe.Err()
	if err == nil {
		t.Fatal("Err() = nil")
	}
	lines := strings.Split(err.Error(), "\n")
	if len(lines) != 4 ||
		lines[0] != "txpoolprobe: 1 pool acquire(s) by a goroutine that already held a connection" ||
		!strings.HasPrefix(lines[1], "txpoolprobe_test.queryOne txpoolprobe_test.go:") ||
		!strings.HasPrefix(lines[2], "\tcalled from txpoolprobe_test."+here+" txpoolprobe_test.go:") ||
		!strings.HasPrefix(lines[3], "\tholding a transaction begun at txpoolprobe_test."+here+" txpoolprobe_test.go:") {
		t.Errorf("Err() =\n%v", err)
	}
}

func TestNoHitAfterTheTransactionEnds(t *testing.T) {
	pool, probe := newPool(t, 4)
	ctx := context.Background()

	tx := begin(t, pool)
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	queryOne(t, pool)

	tx, err := pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable})
	if err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	queryOne(t, pool)

	wantHits(t, probe, 0)
}

func TestBeginTxAndBeginFuncCountAsTransactions(t *testing.T) {
	pool, probe := newPool(t, 4)
	ctx := context.Background()

	tx, err := pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback(ctx) })
	queryOne(t, pool)
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}

	err = pgx.BeginFunc(ctx, pool, func(pgx.Tx) error {
		queryOne(t, pool)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	for i, hit := range wantHits(t, probe, 2) {
		if !hit.InTx {
			t.Errorf("hit %d: InTx = false, want true", i)
		}
	}
}

func TestSecondTransactionInsideATransactionIsAHit(t *testing.T) {
	pool, probe := newPool(t, 4)
	ctx := context.Background()
	begin(t, pool)
	inner := begin(t, pool)
	wantHits(t, probe, 1)

	// With the inner one gone the goroutine still holds the outer one.
	if err := inner.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	queryOne(t, pool)
	wantHits(t, probe, 2)
}

// A goroutine that holds two connections is described by the newer one.
func TestHeldIsTheNewestConnection(t *testing.T) {
	pool, probe := newPool(t, 4)
	ctx := context.Background()
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	begin(t, pool)
	queryOne(t, pool)

	hits := wantHits(t, probe, 2)
	if hits[0].InTx {
		t.Error("first hit: InTx = true, want false: only the plain connection was held")
	}
	if !hits[1].InTx {
		t.Error("second hit: InTx = false, want true: the transaction is the newer connection")
	}
}

func TestPoolQueryWhileRowsAreOpenIsAHit(t *testing.T) {
	pool, probe := newPool(t, 4)
	ctx := context.Background()
	rows, err := pool.Query(ctx, "SELECT generate_series(1, 3)")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if !rows.Next() {
		t.Fatal("no row")
	}
	queryOne(t, pool)
	rows.Close()

	hit := wantHits(t, probe, 1)[0]
	if hit.InTx {
		t.Error("InTx = true, want false: the held connection carries rows, not a transaction")
	}
	if !strings.Contains(hit.String(), "; holds a connection taken at ") {
		t.Errorf("String() = %q", hit.String())
	}
	if err := probe.Err(); err == nil || !strings.Contains(err.Error(), "\n\tholding a connection taken at ") {
		t.Errorf("Err() = %v", err)
	}

	queryOne(t, pool)
	wantHits(t, probe, 1)
}

func TestPoolQueryWhileAConnectionIsAcquiredIsAHit(t *testing.T) {
	pool, probe := newPool(t, 4)
	ctx := context.Background()
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	queryOne(t, pool)
	conn.Release()
	if hit := wantHits(t, probe, 1)[0]; hit.InTx {
		t.Error("InTx = true, want false")
	}

	queryOne(t, pool)
	wantHits(t, probe, 1)
}

func TestAnotherGoroutineIsNotBlamed(t *testing.T) {
	pool, probe := newPool(t, 4)
	ctx := context.Background()
	begin(t, pool)

	done := make(chan error, 1)
	go func() {
		var n int
		done <- pool.QueryRow(ctx, "SELECT 1").Scan(&n)
	}()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	wantHits(t, probe, 0)
}

func TestReleaseOnAnotherGoroutineCounts(t *testing.T) {
	pool, probe := newPool(t, 4)
	ctx := context.Background()
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		conn.Release()
		close(done)
	}()
	<-done

	queryOne(t, pool)
	wantHits(t, probe, 0)
}

// One of two held connections is released elsewhere: the goroutine still
// holds the other.
func TestReleaseOnAnotherGoroutineLeavesTheRest(t *testing.T) {
	pool, probe := newPool(t, 4)
	ctx := context.Background()
	first, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Release()
	second, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Release()
	wantHits(t, probe, 1)

	done := make(chan struct{})
	go func() {
		second.Release()
		close(done)
	}()
	<-done

	queryOne(t, pool)
	wantHits(t, probe, 2)
}

func TestFailedAcquireHoldsNothing(t *testing.T) {
	pool, probe := newPool(t, 4)
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := pool.Begin(cancelled); err == nil {
		t.Fatal("Begin with a cancelled context succeeded")
	}
	queryOne(t, pool)
	wantHits(t, probe, 0)
}

// With one connection in the pool the mistake is a deadlock: the request
// waits for the connection it holds itself. The hit is recorded before the
// wait, so it is there although the query never ran.
func TestHitIsRecordedBeforeTheWait(t *testing.T) {
	pool, probe := newPool(t, 1)
	ctx := context.Background()
	tx := begin(t, pool)

	short, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	var n int
	err := pool.QueryRow(short, "SELECT 1").Scan(&n)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want a deadline error", err)
	}
	wantHits(t, probe, 1)

	// The failed request took nothing, so the transaction is still the only
	// connection held and still usable.
	queryOne(t, tx)
	wantHits(t, probe, 1)
}

func TestReset(t *testing.T) {
	pool, probe := newPool(t, 4)
	begin(t, pool)
	queryOne(t, pool)
	wantHits(t, probe, 1)

	probe.Reset()
	wantHits(t, probe, 0)
	if err := probe.Err(); err != nil {
		t.Fatalf("Err() after Reset = %v", err)
	}

	// Reset forgets the hits, not the transaction that is still open.
	queryOne(t, pool)
	wantHits(t, probe, 1)
}

func TestOnHit(t *testing.T) {
	var seen []txpoolprobe.Hit
	var probe *txpoolprobe.Probe
	pool, probe := newPool(t, 4, txpoolprobe.OnHit(func(h txpoolprobe.Hit) {
		// The callback may use the probe.
		_ = probe.Hits()
		seen = append(seen, h)
	}))
	begin(t, pool)
	queryOne(t, pool)

	if len(seen) != 1 || seen[0].String() != wantHits(t, probe, 1)[0].String() {
		t.Fatalf("OnHit saw %v", seen)
	}
}

func TestOnlyPackages(t *testing.T) {
	pool, probe := newPool(t, 4, txpoolprobe.OnlyPackages("github.com/ozgursarioglan/txpoolprobe_test.queryOne"))
	begin(t, pool)
	queryOne(t, pool)

	hit := wantHits(t, probe, 1)[0]
	if len(hit.Wanted) != 1 || !strings.HasSuffix(hit.Wanted[0].Function, ".queryOne") {
		t.Errorf("Wanted = %v, want the one frame that matches the prefix", hit.Wanted)
	}
	if len(hit.Held) != 0 {
		t.Errorf("Held = %v, want no frame: Begin was not called from queryOne", hit.Held)
	}
	if !strings.HasSuffix(hit.String(), "; holds a transaction begun at ?") {
		t.Errorf("String() = %q", hit.String())
	}
	if err := probe.Err(); err == nil || !strings.Contains(err.Error(), "\ntxpoolprobe_test.queryOne txpoolprobe_test.go:") ||
		!strings.HasSuffix(err.Error(), "\n\tholding a transaction begun at ?") || strings.Contains(err.Error(), "called from") {
		t.Errorf("Err() = %v", err)
	}
}

type queryCounter struct{ n atomic.Int32 }

func (c *queryCounter) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	c.n.Add(1)
	return ctx
}
func (c *queryCounter) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestInstallKeepsAnExistingTracer(t *testing.T) {
	dsn := os.Getenv("TXPOOLPROBE_DSN")
	if dsn == "" {
		if os.Getenv("CI") != "" {
			t.Fatal("TXPOOLPROBE_DSN is not set")
		}
		t.Skip("TXPOOLPROBE_DSN is not set")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	counter := &queryCounter{}
	cfg.ConnConfig.Tracer = counter
	probe := txpoolprobe.New()
	probe.Install(cfg)
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	// A cleanup and not a defer: Close must run after the rollback that begin
	// registers, and cleanups run after defers, last one first.
	t.Cleanup(pool.Close)

	begin(t, pool)
	queryOne(t, pool)

	wantHits(t, probe, 1)
	if counter.n.Load() == 0 {
		t.Error("the tracer that was set before Install saw no query")
	}
}

func TestManyGoroutines(t *testing.T) {
	const workers, rounds = 16, 20
	pool, probe := newPool(t, 2*workers)
	ctx := context.Background()

	run := func(bad bool) error {
		for range rounds {
			tx, err := pool.Begin(ctx)
			if err != nil {
				return err
			}
			// Without effect after Commit; returns the connection if this
			// round stops early.
			defer tx.Rollback(ctx)
			var n int
			if err := tx.QueryRow(ctx, "SELECT 1").Scan(&n); err != nil {
				return err
			}
			if bad {
				if err := pool.QueryRow(ctx, "SELECT 1").Scan(&n); err != nil {
					return err
				}
			}
			if err := tx.Commit(ctx); err != nil {
				return err
			}
			if err := pool.QueryRow(ctx, "SELECT 1").Scan(&n); err != nil {
				return err
			}
		}
		return nil
	}

	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Every second worker makes the mistake once per round.
			errs <- run(i%2 == 1)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	wantHits(t, probe, workers/2*rounds)

	// Everything was returned: a new transaction-free query is no hit.
	probe.Reset()
	queryOne(t, pool)
	wantHits(t, probe, 0)
}

func TestStringsWithoutFrames(t *testing.T) {
	if got := (txpoolprobe.Hit{}).String(); got != "?; holds a connection taken at ?" {
		t.Errorf("empty Hit: %q", got)
	}
	f := txpoolprobe.Frame{Function: "github.com/acme/shop/store.(*Orders).Total", File: "/src/shop/store/orders.go", Line: 42}
	if got := f.String(); got != "store.(*Orders).Total orders.go:42" {
		t.Errorf("Frame: %q", got)
	}
	hit := txpoolprobe.Hit{
		Wanted: []txpoolprobe.Frame{f, f, f, f, f},
		Held:   []txpoolprobe.Frame{{Function: "github.com/acme/shop/service.Confirm", File: "confirm.go", Line: 18}},
		InTx:   true,
	}
	if got := strings.Count(hit.String(), " <- "); got != 3 {
		t.Errorf("String() shows %d frames of the request, want 4: %q", got+1, hit.String())
	}
	if !strings.HasSuffix(hit.String(), "; holds a transaction begun at service.Confirm confirm.go:18") {
		t.Errorf("String() = %q", hit.String())
	}
	if err := txpoolprobe.New().Err(); err != nil {
		t.Errorf("Err() of a new probe = %v", err)
	}
}
