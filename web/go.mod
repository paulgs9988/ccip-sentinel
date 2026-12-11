// Marks this directory as outside the main Go module, so that Go tooling run
// from the repository root (build, vet, lint, test ./...) does not descend
// into node_modules, where some packages ship Go sources.
module github.com/paulgs9988/ccip-sentinel/web

go 1.26
