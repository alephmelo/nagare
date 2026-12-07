package cli

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"

	"github.com/alephmelo/nagare/internal/packs"
)

const packUsage = `Usage:
  nagare packs validate <pack> [--nagare-version VERSION]
  nagare packs inspect <pack> [--nagare-version VERSION]
  nagare packs render <pack> <destination> [--nagare-version VERSION]

Pack is a local directory containing pack.json or a JSON manifest file.
Development builds may supply the engine release to check with --nagare-version.
`

// RunPacks runs an offline pack command and returns its process exit code.
func RunPacks(args []string, nagareVersion string, stdout, stderr io.Writer) int {
	if err := runPacks(args, nagareVersion, stdout, stderr); err != nil {
		_, _ = fmt.Fprintf(stderr, "Error: %v\n", err)
		return 1
	}
	return 0
}

func runPacks(args []string, nagareVersion string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		_, _ = io.WriteString(stderr, packUsage)
		return fmt.Errorf("a pack command is required")
	}
	if args[0] == "--help" || args[0] == "-h" {
		_, err := io.WriteString(stdout, packUsage)
		return err
	}
	count := 1
	switch args[0] {
	case "validate", "inspect":
	case "render":
		count = 2
	default:
		_, _ = io.WriteString(stderr, packUsage)
		return fmt.Errorf("unknown pack command %q", args[0])
	}
	flags := flag.NewFlagSet("packs "+args[0], flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.Usage = func() { _, _ = io.WriteString(stderr, packUsage) }
	versionOverride := flags.String("nagare-version", "", "Release version to check in a development build")
	positional, err := parseInterspersedFlags(flags, args[1:])
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	if err != nil {
		return err
	}
	if len(positional) != count {
		flags.Usage()
		return fmt.Errorf("packs %s expects %d path arguments", args[0], count)
	}
	if *versionOverride != "" {
		if nagareVersion != "" && nagareVersion != "dev" {
			return fmt.Errorf("--nagare-version is available on development builds")
		}
		nagareVersion = *versionOverride
	}
	pack, err := packs.Load(positional[0], nagareVersion)
	if err != nil {
		return err
	}
	switch args[0] {
	case "inspect":
		encoder := json.NewEncoder(stdout)
		encoder.SetIndent("", "  ")
		return encoder.Encode(pack.Inspect())
	case "render":
		if err := pack.Render(positional[1]); err != nil {
			return err
		}
		_, err := fmt.Fprintf(stdout, "Rendered %s %s to %s\n", pack.ID, pack.Version, positional[1])
		return err
	default:
		if err := pack.Validate(); err != nil {
			return err
		}
		_, err := fmt.Fprintf(stdout, "Validated %s %s\n", pack.ID, pack.Version)
		return err
	}
}
