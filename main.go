package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "nts-shows-data: %v\n", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	flags := flag.NewFlagSet("nts-shows-data", flag.ContinueOnError)
	showSlug := flags.String("show", "", "NTS show slug (for example, the-nts-guide-to)")
	outputDir := flags.String("output-dir", "data", "directory where show data is written")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected positional arguments: %s", strings.Join(flags.Args(), " "))
	}
	if strings.TrimSpace(*showSlug) == "" {
		return errors.New("the -show flag is required")
	}
	if err := validateSlug(*showSlug); err != nil {
		return fmt.Errorf("invalid -show value: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()

	show, err := NewClient().FetchShow(ctx, *showSlug)
	if err != nil {
		return err
	}
	if err := WriteShowData(*outputDir, show); err != nil {
		return err
	}
	fmt.Printf("Wrote %d episodes for %q to %s\n", len(show.Episodes), show.ShowSlug, *outputDir)
	return nil
}
