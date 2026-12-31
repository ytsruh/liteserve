//go:build race

package e2e_test

// raceEnabled reports whether this test binary was built with the race
// detector (`go test -race`, as `make test` does). TestMain mirrors it
// when building the subprocess binaries, so server/example code gets
// race-detector coverage too — not just this harness.
const raceEnabled = true
