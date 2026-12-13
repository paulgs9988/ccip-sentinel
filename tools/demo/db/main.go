// Command db creates or drops the database of a local demonstration run.
//
// The demonstration starts fresh development chains every time, so it needs a
// fresh database every time as well: the blocks of an earlier run would
// contradict the new chains. The command connects to the server of the given
// URL and replaces or removes the named database there. On create it prints
// the URL of the new database.
package main

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"
)

// demoName limits the command to databases it could have created itself.
var demoName = regexp.MustCompile(`^sentinel_demo[a-z0-9_]{0,32}$`)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "demo db:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) != 3 || (args[0] != "create" && args[0] != "drop") {
		return errors.New("usage: db <create|drop> <server URL> <database name>")
	}
	action, serverURL, name := args[0], args[1], args[2]
	if !demoName.MatchString(name) {
		return fmt.Errorf("refusing database name %q: only names that begin with sentinel_demo are handled", name)
	}
	target, err := url.Parse(serverURL)
	if err != nil || target.Host == "" {
		return errors.New("the server URL is not a PostgreSQL URL")
	}
	target.Path = "/" + name

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, serverURL)
	if err != nil {
		return fmt.Errorf("connect to the server: %w", err)
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()

	identifier := pgx.Identifier{name}.Sanitize()
	// The name is checked against demoName above and quoted as an identifier.
	if _, err := conn.Exec(ctx, "DROP DATABASE IF EXISTS "+identifier+" WITH (FORCE)"); err != nil { // #nosec G202
		return fmt.Errorf("drop %s: %w", name, err)
	}
	if action == "drop" {
		return nil
	}
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+identifier); err != nil { // #nosec G202
		return fmt.Errorf("create %s: %w", name, err)
	}
	fmt.Println(target.String())
	return nil
}
