module github.com/dualface/go-gbc

go 1.21

require github.com/dualface/go-cli-colorlog v0.0.1

// The upstream go-cli-colorlog module is not fetchable in this environment,
// so it is replaced by a minimal local compatible implementation.
replace github.com/dualface/go-cli-colorlog => ./thirdparty/go-cli-colorlog
