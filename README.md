# txpoolprobe

[![test](https://github.com/ozgursarioglan/txpoolprobe/actions/workflows/test.yml/badge.svg)](https://github.com/ozgursarioglan/txpoolprobe/actions/workflows/test.yml) [![Go Reference](https://pkg.go.dev/badge/github.com/ozgursarioglan/txpoolprobe.svg)](https://pkg.go.dev/github.com/ozgursarioglan/txpoolprobe)

**Your transaction holds a connection. Did a helper inside it just ask the pool for another one?**

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/deadlock-dark.png">
  <img src="assets/deadlock-light.png" width="880" alt="Two requests and a pool of two connections. Each request holds one connection in a transaction and asks the pool for a second one. None is free, so both wait until the context times out. txpoolprobe records each second request.">
</picture>

txpoolprobe is a [pgx](https://github.com/jackc/pgx) tracer for your tests. It names the call, and the transaction it happened in, from a single request:

```
txpoolprobe: 1 pool acquire(s) by a goroutine that already held a connection
prices.Lookup prices.go:11
	called from orders.(*Service).Confirm confirm.go:25
	called from orders_test.TestConfirmUsesOneConnection confirm_test.go:30
	holding a transaction begun at orders.(*Service).Confirm confirm.go:16
```

## Use

```
go get github.com/ozgursarioglan/txpoolprobe
```

```go
probe := txpoolprobe.New()
probe.Install(cfg) // cfg is your *pgxpool.Config, before the pool is created
pool, err := pgxpool.NewWithConfig(ctx, cfg)

// ... run the code under test on pool ...

if err := probe.Err(); err != nil {
	t.Fatal(err)
}
```

It finds the same mistake behind open rows (a pool query inside a `rows.Next()` loop) and behind a connection from `pool.Acquire`.

## Limits

- For tests, not for a production pool: it walks the call stack on every acquire.
- It works per goroutine. A transaction in one goroutine and pool queries in its child goroutines are not found.
- Needs pgx v5.9.2 or newer.

Options and the rest of the fine print are in the [package documentation](https://pkg.go.dev/github.com/ozgursarioglan/txpoolprobe).

## Where it comes from

txpoolprobe comes out of [Hadron](https://www.usehadron.com), an ERP written in Go. There this mistake made a test suite of ninety seconds run for ten minutes and made a request fail after about twelve seconds, and nothing in the errors pointed at the cause. A probe like this one now guards Hadron's integration tests; the version here was rewritten for general use.

## Development

The tests need PostgreSQL: set `TXPOOLPROBE_DSN` to a connection string and run `go test -race ./...`.

## License

[MIT](LICENSE)
