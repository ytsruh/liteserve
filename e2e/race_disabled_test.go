//go:build !race

package e2e_test

// raceEnabled is false for plain `go test` / `make e2e` runs: subprocess
// binaries are built normally (fast, no CGO), while `go test -race`
// (see race_enabled_test.go) builds them with the race detector.
const raceEnabled = false
