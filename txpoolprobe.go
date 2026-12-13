// Package txpoolprobe finds code that asks a pgx connection pool for a
// connection while it already holds one.
//
// A function begins a transaction on the pool and then calls a helper that
// runs its query on the pool instead of on the transaction. The request now
// holds two connections. Nothing fails while the pool has spare connections.
// When the pool is small and requests arrive together, each one holds its
// first connection and waits for a second that the others are holding, until
// the context times out. The error names the query that waited, not the
// transaction that caused the wait, and the call is often several helpers
// deep, so reading the code rarely finds it.
//
// A Probe is a pgx tracer that sees every acquire and release of a pool. It
// remembers which goroutine holds which connection and records a [Hit] when a
// goroutine that holds one asks for another, before the wait begins. Open
// rows hold a connection in the same way as a transaction, so a pool query
// inside a rows loop is recorded too.
//
// A Probe is for tests and for measurements. It walks the call stack on every
// acquire; do not install it on a production pool.
//
//	cfg, _ := pgxpool.ParseConfig(dsn)
//	probe := txpoolprobe.New()
//	probe.Install(cfg)
//	pool, _ := pgxpool.NewWithConfig(ctx, cfg)
//
//	// ... run the code under test on pool ...
//
//	if err := probe.Err(); err != nil {
//		t.Fatal(err)
//	}
//
// What it does not see, and what it sees too much of:
//
//   - It works per goroutine. A transaction held by one goroutine while its
//     child goroutines query the pool is the same mistake, and is not found.
//   - A connection belongs to the goroutine that took it until it is
//     released, by any goroutine. Code that hands connections from one
//     goroutine to another gets hits that are not mistakes.
//   - A hijacked connection is never released, so it counts as held for good.
//   - The goroutine number is read from the stack trace header, because Go
//     has no public call for it.
package txpoolprobe

import (
	"context"
	"errors"
	"fmt"
	"path"
	"runtime"
	"strconv"
	"strings"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/multitracer"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Probe records the hits of the pools it is installed on. The zero value is
// not usable; create one with [New]. A Probe is safe for concurrent use.
type Probe struct {
	only  []string
	onHit func(Hit)

	mu sync.Mutex
	// held has an entry for every connection that is out of the pool.
	held map[*pgx.Conn]holder
	// byGoroutine lists the connections a goroutine took, oldest first.
	byGoroutine map[uint64][]*pgx.Conn
	hits        []Hit
}

type holder struct {
	goroutine uint64
	frames    []Frame
	inTx      bool
}

// Option changes how a Probe reports.
type Option func(*Probe)

// OnlyPackages keeps only the stack frames of functions whose full name
// starts with one of the prefixes, such as "github.com/acme/shop/". Without
// it, the frames of pgx, of the Go runtime and of the testing package are
// left out and all others are kept.
func OnlyPackages(prefixes ...string) Option {
	return func(p *Probe) { p.only = append(p.only, prefixes...) }
}

// OnHit calls fn for every hit, on the goroutine that caused it and before
// that goroutine starts to wait for its second connection.
func OnHit(fn func(Hit)) Option {
	return func(p *Probe) { p.onHit = fn }
}

// New returns a Probe with no hits.
func New(opts ...Option) *Probe {
	p := &Probe{
		held:        map[*pgx.Conn]holder{},
		byGoroutine: map[uint64][]*pgx.Conn{},
	}
	for _, opt := range opts {
		opt(p)
	}
	return p
}

// Install adds the probe to a pool configuration. Call it before
// pgxpool.NewWithConfig. A tracer that is already set keeps working: both are
// combined with pgx's multitracer.
func (p *Probe) Install(cfg *pgxpool.Config) {
	if cfg.ConnConfig.Tracer == nil {
		cfg.ConnConfig.Tracer = p
		return
	}
	cfg.ConnConfig.Tracer = multitracer.New(cfg.ConnConfig.Tracer, p)
}

// Hits returns a copy of the hits recorded so far, oldest first.
func (p *Probe) Hits() []Hit {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]Hit(nil), p.hits...)
}

// Reset forgets the recorded hits. It does not forget which connections are
// held, so it can be called while the pool is in use.
func (p *Probe) Reset() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.hits = nil
}

// Err returns nil if there are no hits, and otherwise an error that lists
// them, one stack frame per line:
//
//	txpoolprobe: 1 pool acquire(s) by a goroutine that already held a connection
//	prices.Lookup prices.go:11
//		called from orders.(*Service).Confirm confirm.go:25
//		holding a transaction begun at orders.(*Service).Confirm confirm.go:16
func (p *Probe) Err() error {
	hits := p.Hits()
	if len(hits) == 0 {
		return nil
	}
	var b strings.Builder
	fmt.Fprintf(&b, "txpoolprobe: %d pool acquire(s) by a goroutine that already held a connection", len(hits))
	for _, h := range hits {
		wanted := h.shown()
		b.WriteString("\n")
		if len(wanted) == 0 {
			b.WriteString("?")
		}
		for i, f := range wanted {
			if i > 0 {
				b.WriteString("\n\tcalled from ")
			}
			b.WriteString(f.String())
		}
		b.WriteString("\n\t")
		b.WriteString(h.holding())
	}
	return errors.New(b.String())
}

// Hit is one request for a pool connection by a goroutine that already held
// one.
type Hit struct {
	// Wanted is the call stack of the request, innermost frame first.
	Wanted []Frame
	// Held is the call stack that took the connection the goroutine already
	// held, innermost frame first. If it held several, this is the newest.
	Held []Frame
	// InTx reports whether the held connection was taken by Pool.Begin or
	// Pool.BeginTx, that is, whether it carries a transaction.
	InTx bool
}

// String describes the hit on one line: up to four frames of the request,
// then where the held connection was taken.
//
//	store.(*Orders).Total orders.go:42 <- service.Confirm confirm.go:31; holds a transaction begun at service.Confirm confirm.go:18
func (h Hit) String() string {
	wanted := h.shown()
	parts := make([]string, len(wanted))
	for i, f := range wanted {
		parts[i] = f.String()
	}
	s := strings.Join(parts, " <- ")
	if s == "" {
		s = "?"
	}
	where := "?"
	if len(h.Held) > 0 {
		where = h.Held[0].String()
	}
	if h.InTx {
		return s + "; holds a transaction begun at " + where
	}
	return s + "; holds a connection taken at " + where
}

// shown is the part of the request's stack that the texts print.
func (h Hit) shown() []Frame {
	if len(h.Wanted) > 4 {
		return h.Wanted[:4]
	}
	return h.Wanted
}

// holding says what the goroutine held and where it took it.
func (h Hit) holding() string {
	where := "?"
	if len(h.Held) > 0 {
		where = h.Held[0].String()
	}
	if h.InTx {
		return "holding a transaction begun at " + where
	}
	return "holding a connection taken at " + where
}

// Frame is one function call in a stack.
type Frame struct {
	// Function is the full name: "github.com/acme/shop/store.(*Orders).Total".
	Function string
	// File is the path of the source file as the compiler recorded it.
	File string
	Line int
}

// String gives the function without the directories of its import path, and
// the file without its directories: "store.(*Orders).Total orders.go:42".
func (f Frame) String() string {
	return path.Base(f.Function) + " " + path.Base(f.File) + ":" + strconv.Itoa(f.Line)
}

type pendingKey struct{}

// pending is what TraceAcquireStart learns and TraceAcquireEnd needs.
type pending struct {
	goroutine uint64
	frames    []Frame
	inTx      bool
}

// TraceAcquireStart implements pgxpool.AcquireTracer.
func (p *Probe) TraceAcquireStart(ctx context.Context, _ *pgxpool.Pool, _ pgxpool.TraceAcquireStartData) context.Context {
	frames, inTx := p.callers()
	pend := &pending{goroutine: goroutineID(), frames: frames, inTx: inTx}

	var hit *Hit
	p.mu.Lock()
	if conns := p.byGoroutine[pend.goroutine]; len(conns) > 0 {
		h := p.held[conns[len(conns)-1]]
		hit = &Hit{Wanted: frames, Held: h.frames, InTx: h.inTx}
		p.hits = append(p.hits, *hit)
	}
	p.mu.Unlock()

	if hit != nil && p.onHit != nil {
		p.onHit(*hit)
	}
	return context.WithValue(ctx, pendingKey{}, pend)
}

// TraceAcquireEnd implements pgxpool.AcquireTracer.
func (p *Probe) TraceAcquireEnd(ctx context.Context, _ *pgxpool.Pool, data pgxpool.TraceAcquireEndData) {
	if data.Err != nil || data.Conn == nil {
		return
	}
	pend, _ := ctx.Value(pendingKey{}).(*pending)
	if pend == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.held[data.Conn] = holder{goroutine: pend.goroutine, frames: pend.frames, inTx: pend.inTx}
	p.byGoroutine[pend.goroutine] = append(p.byGoroutine[pend.goroutine], data.Conn)
}

// TraceRelease implements pgxpool.ReleaseTracer. The connection counts as
// returned whichever goroutine releases it.
func (p *Probe) TraceRelease(_ *pgxpool.Pool, data pgxpool.TraceReleaseData) {
	p.mu.Lock()
	defer p.mu.Unlock()
	h, ok := p.held[data.Conn]
	if !ok {
		return
	}
	delete(p.held, data.Conn)
	conns := p.byGoroutine[h.goroutine]
	for i, c := range conns {
		if c == data.Conn {
			conns = append(conns[:i], conns[i+1:]...)
			break
		}
	}
	if len(conns) == 0 {
		delete(p.byGoroutine, h.goroutine)
	} else {
		p.byGoroutine[h.goroutine] = conns
	}
}

// TraceQueryStart and TraceQueryEnd implement pgx.QueryTracer, which every
// tracer in a connection configuration must. The probe does not look at
// queries.
func (p *Probe) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}

// TraceQueryEnd implements pgx.QueryTracer.
func (p *Probe) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// callers returns the frames to report for the current call stack and
// whether the stack goes through Pool.Begin or Pool.BeginTx.
func (p *Probe) callers() (frames []Frame, inTx bool) {
	pcs := make([]uintptr, 64)
	// Skip runtime.Callers, this function and the tracer method, so that no
	// frame of this package is in the result.
	n := runtime.Callers(3, pcs)
	it := runtime.CallersFrames(pcs[:n])
	for {
		f, more := it.Next()
		if strings.Contains(f.Function, "pgxpool.(*Pool).Begin") {
			inTx = true
		}
		if p.keep(f.Function) {
			frames = append(frames, Frame{Function: f.Function, File: f.File, Line: f.Line})
		}
		if !more {
			break
		}
	}
	return frames, inTx
}

func (p *Probe) keep(function string) bool {
	if function == "" {
		return false
	}
	if len(p.only) > 0 {
		for _, prefix := range p.only {
			if strings.HasPrefix(function, prefix) {
				return true
			}
		}
		return false
	}
	for _, prefix := range []string{"github.com/jackc/pgx/", "github.com/jackc/puddle/", "runtime.", "testing."} {
		if strings.HasPrefix(function, prefix) {
			return false
		}
	}
	return true
}

// goroutineID reads the number from the "goroutine 123 [running]:" header of
// the stack trace. Go has no public call for it. The numbers are not reused
// within a process.
func goroutineID() uint64 {
	var buf [64]byte
	s := string(buf[:runtime.Stack(buf[:], false)])
	s = strings.TrimPrefix(s, "goroutine ")
	if i := strings.IndexByte(s, ' '); i > 0 {
		s = s[:i]
	}
	id, _ := strconv.ParseUint(s, 10, 64)
	return id
}
