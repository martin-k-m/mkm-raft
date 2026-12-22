// A separate module on purpose: the quorum store itself has no third-party
// dependencies, and the dashboard needs a Postgres driver.
module github.com/martin-k-m/quorum/dashboard

go 1.25

require github.com/martin-k-m/quorum v0.0.0

replace github.com/martin-k-m/quorum => ../
