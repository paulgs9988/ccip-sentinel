// Package core holds the domain types, the interfaces between packages and the
// error taxonomy that every other package shares.
//
// It is the contract the rest of the code base is built against: other packages
// import core, and core imports nothing but the standard library and the
// PostgreSQL driver types that appear in transactional interfaces. Behaviour
// that is not visible in a signature is stated in the doc comment of the
// interface it belongs to, and docs/spec/ARCHITECTURE.md explains how the
// pieces fit together.
package core
