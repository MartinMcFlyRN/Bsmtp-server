package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"text/tabwriter"
	"time"
)

const queueUsage = `usage: bsmtp queue <command> [options]

Commands:
  stats   [-domains] [-top N]               show how many emails are in each state
  flush   [-from A] [-to A] [-domain D]     retry deferred emails now, resume paused domains
  remove  (-from A | -to A | -domain D | -all)  delete emails from the queue

Every command accepts -config <file> (default bsmtp.toml).
When the server is running, commands are executed by it through
<queue dir>/control.sock; otherwise the queue is opened directly.
`

// queueCommand implements `bsmtp queue ...` and returns the exit code.
func queueCommand(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] == "-h" || args[0] == "help" {
		fmt.Fprint(stderr, queueUsage)
		return 2
	}
	sub := args[0]
	fs := flag.NewFlagSet("bsmtp queue "+sub, flag.ContinueOnError)
	fs.SetOutput(stderr)
	configPath := fs.String("config", defaultConfigPath, "path to the configuration file")

	var filter QueueFilter
	var byDomain, all bool
	var top int
	switch sub {
	case "stats":
		fs.BoolVar(&byDomain, "domains", false, "break down by destination domain (reads every entry)")
		fs.IntVar(&top, "top", 20, "with -domains, show only the N largest domains (0 = all)")
	case "flush", "remove":
		fs.StringVar(&filter.From, "from", "", "only emails with this envelope sender")
		fs.StringVar(&filter.To, "to", "", "only emails to this recipient")
		fs.StringVar(&filter.Domain, "domain", "", "only emails to this destination domain")
		if sub == "remove" {
			fs.BoolVar(&all, "all", false, "remove every email in the queue")
		}
	default:
		fmt.Fprintf(stderr, "unknown command %q\n\n%s", sub, queueUsage)
		return 2
	}
	if err := fs.Parse(args[1:]); err != nil {
		return 2
	}
	if sub == "remove" && filter.empty() && !all {
		fmt.Fprintln(stderr, "remove needs a filter (-from, -to, -domain) or -all")
		return 2
	}

	explicit := false
	fs.Visit(func(f *flag.Flag) { explicit = explicit || f.Name == "config" })
	cfg, err := loadConfig(*configPath, explicit)
	if err != nil && !(errors.Is(err, os.ErrNotExist) && !explicit) {
		fmt.Fprintf(stderr, "config %s: %v\n", *configPath, err)
		return 1
	}

	log.SetOutput(io.Discard) // queue internals log for the server, not here
	defer log.SetOutput(os.Stderr)
	resp, viaServer, err := sendAdmin(cfg.queueConfig(), adminRequest{Cmd: sub, Filter: filter, ByDomain: byDomain})
	if err == nil && resp.Error != "" {
		err = errors.New(resp.Error)
	}
	if err != nil {
		fmt.Fprintln(stderr, "error:", err)
		return 1
	}

	switch sub {
	case "stats":
		printStats(stdout, resp.Stats, top)
	case "flush":
		fmt.Fprintf(stdout, "%d deferred emails scheduled for immediate retry\n", resp.Count)
	case "remove":
		fmt.Fprintf(stdout, "%d emails removed\n", resp.Count)
		if resp.InFlight > 0 {
			fmt.Fprintf(stdout, "%d matching emails are being delivered right now and will complete\n", resp.InFlight)
		}
	}
	if viaServer {
		fmt.Fprintln(stderr, "(executed by the running server)")
	} else {
		fmt.Fprintln(stderr, "(server not running: queue opened directly)")
	}
	return 0
}

func printStats(w io.Writer, st *AdminStats, top int) {
	fmt.Fprintf(w, "%-9s %10d\n", "incoming", st.Incoming)
	fmt.Fprintf(w, "%-9s %10d   (%d being delivered)\n", "active", st.Active, st.InFlight)
	fmt.Fprintf(w, "%-9s %10d\n", "deferred", st.Deferred)
	fmt.Fprintf(w, "%-9s %10d\n", "corrupt", st.Corrupt)
	fmt.Fprintf(w, "%-9s %10d\n", "total", st.Incoming+st.Active+st.Deferred)
	for _, p := range st.Paused {
		fmt.Fprintf(w, "paused    %s until %s (resume now with: bsmtp queue flush -domain %s)\n",
			p.Domain, p.Until.Local().Format(time.TimeOnly), p.Domain)
	}

	if st.Domains == nil {
		return
	}
	fmt.Fprintln(w)
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', tabwriter.AlignRight)
	fmt.Fprintln(tw, "DOMAIN\tINCOMING\tACTIVE\tDEFERRED\tTOTAL\t")
	for i, d := range st.Domains {
		if top > 0 && i == top {
			fmt.Fprintf(tw, "… %d more domains\t\t\t\t\t\n", len(st.Domains)-top)
			break
		}
		fmt.Fprintf(tw, "%s\t%d\t%d\t%d\t%d\t\n", d.Domain, d.Incoming, d.Active, d.Deferred, d.Total())
	}
	tw.Flush()
}
