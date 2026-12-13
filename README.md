# txpoolprobe

[![test](https://github.com/ozgursarioglan/txpoolprobe/actions/workflows/test.yml/badge.svg)](https://github.com/ozgursarioglan/txpoolprobe/actions/workflows/test.yml) [![Go Reference](https://pkg.go.dev/badge/github.com/ozgursarioglan/txpoolprobe.svg)](https://pkg.go.dev/github.com/ozgursarioglan/txpoolprobe)

Finds Go code that asks a [pgx](https://github.com/jackc/pgx) connection pool for a second connection while it still holds one.

```go
tx, _ := pool.Begin(ctx)
defer tx.Rollback(ctx)

tx.Exec(ctx, "UPDATE orders SET status = 'confirmed' WHERE id = $1", id)

// Three calls down, a helper runs its query on the pool, not on tx.
// This request now holds two connections.
price, _ := prices.Lookup(ctx, pool, id)
```

Nothing fails while the pool has spare connections. On a small pool under load, every request holds its first connection and waits for a second that the others are holding, until the context times out. The error names the query that waited, not the transaction that caused the wait.

txpoolprobe catches it in a test, with one request and a pool of any size:

```
txpoolprobe: 1 pool acquire(s) by a goroutine that already held a connection:
	prices.Lookup prices.go:11 <- orders.(*Service).Confirm confirm.go:25 <- orders_test.TestConfirmUsesOneConnection confirm_test.go:30; holds a transaction begun at orders.(*Service).Confirm confirm.go:16
```

## Use

```
go get github.com/ozgursarioglan/txpoolprobe
```

```go
func TestConfirmUsesOneConnection(t *testing.T) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	probe := txpoolprobe.New()
	probe.Install(cfg) // before the pool is created

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	if err := orders.NewService(pool).Confirm(ctx, 1001); err != nil {
		t.Fatal(err)
	}

	if err := probe.Err(); err != nil {
		t.Fatal(err)
	}
}
```

`probe.Hits()` returns the same findings as values: the call stack of the request, the call stack that took the connection already held, and whether that connection carries a transaction.

Two options: `txpoolprobe.OnlyPackages("github.com/acme/shop/")` keeps only your own frames in the stacks, and `txpoolprobe.OnHit(fn)` calls you at the moment of a hit, before the wait begins.

## What counts as a hit

A goroutine asks the pool for a connection while a connection it took earlier is still out. That covers:

- a pool query, or a second `Begin`, inside a transaction
- a pool query inside a `rows.Next()` loop over a pool query
- a pool query while a connection from `pool.Acquire` is not yet released

## Know before you use it

- **For tests and measurements.** The probe walks the call stack on every acquire. Do not install it on a production pool.
- **It works per goroutine.** A transaction held by one goroutine while its child goroutines query the pool is the same mistake, and the probe does not see it.
- **A connection belongs to the goroutine that took it** until it is released, by any goroutine. If you hand connections from one goroutine to another, expect hits that are not mistakes.
- **A hijacked connection is never released**, so the probe keeps counting it as held.
- It reads the goroutine number from the stack trace header, because Go has no public call for it.
- A tracer that is already set on the configuration keeps working: `Install` combines the two.

Needs pgx v5.9.2 or newer and a Go version that pgx supports. The tests run against PostgreSQL 16 with pgx v5.9.2 and with the newest pgx.

## Where it comes from

txpoolprobe comes out of [Hadron](https://www.usehadron.com), an ERP written in Go where every production confirmation, goods movement and journal entry of a request shares one database transaction. There the mistake made a test suite of ninety seconds run for ten minutes, with unrelated tests timing out, and made a request fail after about twelve seconds when the pool had one free connection. Nothing in the errors pointed at the cause. A probe like this one now guards Hadron's integration tests.

The version here was rewritten for general use. It follows connections and not only transactions, so it also finds the mistake behind open rows and acquired connections.

## Development

The tests need a PostgreSQL server:

```
docker run -d --rm -e POSTGRES_PASSWORD=postgres -p 127.0.0.1:5432:5432 postgres:16-alpine
export TXPOOLPROBE_DSN='postgres://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable'
go test -race ./...
```

Without `TXPOOLPROBE_DSN` the tests that need a database are skipped.

## License

[MIT](LICENSE)
