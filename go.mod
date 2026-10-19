module github.com/Easlkad/rush

go 1.27.0

toolchain go1.27.2

require (
	github.com/Easlkad/quorum v0.0.0
	github.com/Easlkad/relay v0.0.0
	github.com/jackc/pgx/v5 v5.11.0
)

require (
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	github.com/jackc/puddle/v2 v2.2.2 // indirect
	golang.org/x/sync v0.23.0 // indirect
	golang.org/x/text v0.42.0 // indirect
)

replace github.com/Easlkad/quorum => ../quorum

replace github.com/Easlkad/relay => ../relay

replace conveyor => ../conveyor
