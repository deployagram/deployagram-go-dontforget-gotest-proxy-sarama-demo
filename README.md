# Deployagram Go Don't Forget Demo (gotest, httptest, sarama)

A Go consumer that reads book suggestions from Kafka with the **sarama** client and emails each one to the Emailer. The Emailer is an `httptest` double, reached through the Deployagram HTTP Proxy. The tests use the standard `testing` package and testify, and run against a real Kafka broker and Schema Registry in Docker.

## Build

```bash
GOWORK=off go build ./...
```

## Run the tests

```bash
set -a; source .env; set +a
go test ./test -v
```

## Git history

1. `Add failing tests for Don't Forget (sarama)`
2. `Add the Don't Forget application (sarama); the tests pass`
3. `Instrument the Don't Forget tests with Deployagram`: the Proxy routes the Emailer calls to the double, `kafka-sarama` reports each message before the handler runs, and each test's end is marked.

## Known limits

* The `deployagram-go` packages are pinned to their published versions, so this repository can be checked out alone.

## License Files

You will need to obtain a license to be able to use Deployagram. This can be done through the deployagram.com site.
