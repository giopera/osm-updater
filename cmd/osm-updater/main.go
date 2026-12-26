// Command osm-updater keeps the OpenStreetMap features requested by other
// programs up to date in PostGIS.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/giopera/osm-updater/internal/api"
	"github.com/giopera/osm-updater/internal/config"
	"github.com/giopera/osm-updater/internal/db"
	"github.com/giopera/osm-updater/internal/osmdata"
	"github.com/giopera/osm-updater/internal/subs"
	"github.com/giopera/osm-updater/internal/updater"
)

const usage = `osm-updater ` + config.Version + `: keeps the OpenStreetMap features requested by other programs up to date in PostGIS

Usage: osm-updater <command> [arguments]

Commands:
  loop [--once]                 run the update loop (default)
  serve                         run the control API (LISTEN, default :8000)
  import                        re-import every subscription from a fresh extract now
  replicate                     apply one batch of diffs now
  list                          list subscriptions
  subscribe <name> <filter>... [--description TEXT] [--areas=true|false] [--members=true|false]
                                create or change a subscription; filters are osmium
                                tags-filter expressions, e.g. nwr/amenity=charging_station;
                                --areas=true adds the polygons of relations,
                                --members=true their members
  unsubscribe <name>            delete a subscription
  add-client <name> [--password PW]
                                create a database login for a client program
  healthcheck [url]             print what the control API answers, exit 0 on HTTP 200
                                (default http://127.0.0.1:8000/healthz)
  version                       print the version

Configuration comes from environment variables (see README.md).
`

// flagValue removes "--name value" or "--name=value" from args.
func flagValue(args []string, name string) (string, []string, bool) {
	var rest []string
	val, found := "", false
	for i := 0; i < len(args); i++ {
		a := args[i]
		switch {
		case a == "--"+name && i+1 < len(args):
			val, found = args[i+1], true
			i++
		case strings.HasPrefix(a, "--"+name+"="):
			val, found = strings.TrimPrefix(a, "--"+name+"="), true
		default:
			rest = append(rest, a)
		}
	}
	return val, rest, found
}

func printJSON(v any) {
	b, _ := json.MarshalIndent(v, "", "  ")
	fmt.Println(string(b))
}

func die(err error) {
	slog.Error(err.Error())
	os.Exit(1)
}

func healthcheck(url string) {
	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	defer resp.Body.Close()
	io.Copy(os.Stdout, resp.Body)
	fmt.Println()
	if resp.StatusCode != 200 {
		fmt.Fprintln(os.Stderr, "HTTP", resp.StatusCode)
		os.Exit(1)
	}
}

func main() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, nil)))
	args := os.Args[1:]
	cmd := "loop"
	if len(args) > 0 {
		cmd, args = args[0], args[1:]
	}
	switch cmd {
	case "-h", "--help", "help":
		fmt.Print(usage)
		return
	case "version", "--version":
		fmt.Println(config.Version)
		return
	case "healthcheck":
		url := "http://127.0.0.1:8000/healthz"
		if len(args) > 0 {
			url = args[0]
		}
		healthcheck(url)
		return
	}

	cfg, err := config.Load()
	if err != nil {
		die(err)
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil && cmd == "loop" {
		die(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	retries := 60
	if cmd == "loop" || cmd == "serve" {
		retries = -1 // services wait for the database however long it takes
	}
	pool, err := db.Connect(ctx, cfg.DatabaseURL, 4, retries)
	if err != nil {
		die(fmt.Errorf("database: %w", err))
	}
	defer pool.Close()
	if err := db.Migrate(ctx, pool); err != nil {
		die(fmt.Errorf("schema: %w", err))
	}

	if err := run(ctx, cfg, pool, cmd, args); err != nil {
		die(err)
	}
}

func run(ctx context.Context, cfg *config.Config, pool *pgxpool.Pool, cmd string, args []string) error {
	switch cmd {
	case "loop":
		once := len(args) > 0 && args[0] == "--once"
		u := &updater.Updater{Cfg: cfg, Pool: pool, Backoff: updater.NewBackoff()}
		u.Loop(ctx, once)
	case "serve":
		return (&api.Server{Cfg: cfg, Pool: pool}).Serve(ctx)
	case "import":
		res, err := osmdata.ImportExtract(ctx, cfg, pool, true)
		if err != nil {
			return err
		}
		printJSON(res)
	case "replicate":
		res, err := osmdata.ReplicateOnce(ctx, cfg, pool)
		if err != nil {
			return err
		}
		printJSON(res)
	case "list":
		all, err := subs.List(ctx, pool)
		if err != nil {
			return err
		}
		if all == nil {
			all = []*subs.Subscription{}
		}
		printJSON(all)
	case "subscribe":
		desc, rest, ok := flagValue(args, "description")
		areasFlag, rest, okAreas := flagValue(rest, "areas")
		membersFlag, rest, okMembers := flagValue(rest, "members")
		if len(rest) < 2 {
			return fmt.Errorf("usage: osm-updater subscribe <name> <filter>... [--description TEXT] [--areas=true|false] [--members=true|false]")
		}
		var d *string
		if ok {
			d = &desc
		}
		spec := subs.Spec{Filters: rest[1:], Description: d}
		if okAreas {
			b, err := strconv.ParseBool(areasFlag)
			if err != nil {
				return fmt.Errorf("--areas: true or false")
			}
			spec.Areas = &b
		}
		if okMembers {
			b, err := strconv.ParseBool(membersFlag)
			if err != nil {
				return fmt.Errorf("--members: true or false")
			}
			spec.Members = &b
		}
		s, err := subs.Put(ctx, pool, rest[0], spec)
		if err != nil {
			return err
		}
		printJSON(s)
	case "unsubscribe":
		if len(args) != 1 {
			return fmt.Errorf("usage: osm-updater unsubscribe <name>")
		}
		found, err := subs.Delete(ctx, pool, args[0])
		if err != nil {
			return err
		}
		if found {
			fmt.Println("deleted")
		} else {
			fmt.Println("not found")
		}
	case "add-client":
		pw, rest, _ := flagValue(args, "password")
		if len(rest) != 1 {
			return fmt.Errorf("usage: osm-updater add-client <name> [--password PW]")
		}
		url, err := updater.AddClient(ctx, pool, rest[0], pw)
		if err != nil {
			return err
		}
		fmt.Println(url)
	default:
		fmt.Fprint(os.Stderr, usage)
		return fmt.Errorf("unknown command %q", cmd)
	}
	return nil
}
