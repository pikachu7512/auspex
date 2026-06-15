-- A separate database for integration tests, so `go test` never touches dev data.
CREATE DATABASE auspex_test OWNER auspex;
