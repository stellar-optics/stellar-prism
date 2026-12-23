package cli

import (
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
	"go.yaml.in/yaml/v3"
)

// newConfigCmd builds `prism config` with its show and validate
// subcommands. Neither contacts the network: show prints the resolved
// configuration with each value's source, validate checks a file
// offline. Both reuse applyConfigSources, the same resolution every
// other command runs, so what they report cannot diverge from what a
// stream would actually use.
func newConfigCmd(g *globalFlags, stdout, stderr io.Writer) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "config",
		Short: "Show or validate the resolved prism configuration",
		// The root PersistentPreRunE would resolve configuration into
		// this command's own flags; show/validate resolve it themselves,
		// for the target command or file, so they opt out.
		PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
			if _, err := parseColorMode(g.color); err != nil {
				return err
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			return cmd.Help()
		},
	}
	cmd.AddCommand(newConfigShowCmd(g, stdout, stderr))
	cmd.AddCommand(newConfigValidateCmd(g, stdout, stderr))
	return cmd
}

func newConfigShowCmd(g *globalFlags, stdout, stderr io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:   "show [command] [-- <flags>]",
		Short: "Print the effective configuration for a command, with each value's source",
		Long: `Print the configuration a command would run with, as YAML.

Every value is annotated with where it came from: flag, env:PRISM_X,
file:/path or default, following the usual precedence (CLI flag >
PRISM_* environment > config file > default). Secret values are
redacted. Flags after -- are parsed as the target command's own flags,
so their effect on precedence can be inspected without streaming:

  prism config show events -- --page-size 500`,
		Args: cobra.ArbitraryArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			target, flagArgs, err := resolveShowTarget(cmd.Root(), args, cmd.Flags().ArgsLenAtDash())
			if err != nil {
				return err
			}
			// Parse the target's flags from after -- so flag-sourced
			// values show as such. Inherited persistent flags are part
			// of the target's flag set once cobra has merged them.
			target.Flags().AddFlagSet(target.InheritedFlags())
			if len(flagArgs) > 0 {
				if err := target.Flags().Parse(flagArgs); err != nil {
					return err
				}
			}
			// Persistent flags already parsed on the root (for example
			// --color) count as flag-sourced for the target too.
			cmd.Root().PersistentFlags().Visit(func(f *pflag.Flag) {
				if tf := target.Flags().Lookup(f.Name); tf != nil && !tf.Changed {
					_ = target.Flags().Set(f.Name, f.Value.String())
				}
			})

			src := defaultConfigSources(g.configFile)
			sources, err := applyConfigSourcesWithProvenance(target, src)
			if err != nil {
				return err
			}
			return writeConfigShow(stdout, target, src, sources)
		},
	}
}

// resolveShowTarget maps `config show [command...] [-- flags]` to the
// command whose configuration is shown. With no command it is the root.
func resolveShowTarget(root *cobra.Command, args []string, dashAt int) (*cobra.Command, []string, error) {
	// Cobra removes the "--" separator and reports where it was.
	path := args
	var flagArgs []string
	if dashAt >= 0 && dashAt < len(args) {
		path, flagArgs = args[:dashAt], args[dashAt:]
	}
	target := root
	for _, name := range path {
		var next *cobra.Command
		for _, sub := range target.Commands() {
			if sub.Name() == name || sub.HasAlias(name) {
				next = sub
				break
			}
		}
		if next == nil {
			return nil, nil, fmt.Errorf("unknown command %q for config show", strings.Join(path, " "))
		}
		target = next
	}
	return target, flagArgs, nil
}

// writeConfigShow renders the resolved configuration as YAML with a
// source annotation per value. Secrets are redacted and credentials are
// stripped from URL values.
func writeConfigShow(stdout io.Writer, target *cobra.Command, src configSources, sources map[string]string) error {
	section := commandSection(target)
	if section == "" {
		section = "(root)"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "command: %s\n", section)
	layers := configFileLayers(src)
	if len(layers) > 0 {
		b.WriteString("config_files:\n")
		// Lowest precedence first, the order they are merged in.
		for i := len(layers) - 1; i >= 0; i-- {
			fmt.Fprintf(&b, "  - %s\n", strconv.Quote(layers[i].path))
		}
	}
	b.WriteString("values:\n")

	var names []string
	target.Flags().VisitAll(func(f *pflag.Flag) {
		if f.Name != "help" {
			names = append(names, f.Name)
		}
	})
	sort.Strings(names)
	secretMain, _ := secretFlagNames()
	for _, name := range names {
		f := target.Flags().Lookup(name)
		value := f.Value.String()
		if secretMain[name] || IsSecretKey(name) {
			if value != "" {
				value = SecretRedacted
			}
		} else {
			value = RedactURL(value)
		}
		source := sources[name]
		if source == "" {
			source = "default"
		}
		fmt.Fprintf(&b, "  %s:\n", name)
		fmt.Fprintf(&b, "    value: %s\n", strconv.Quote(value))
		fmt.Fprintf(&b, "    source: %s\n", strconv.Quote(source))
	}
	_, err := io.WriteString(stdout, b.String())
	return err
}

func newConfigValidateCmd(g *globalFlags, stdout, stderr io.Writer) *cobra.Command {
	return &cobra.Command{
		Use:   "validate [file]",
		Short: "Validate a config file offline, rejecting unknown keys and invalid values",
		Long: `Load and validate a config file without contacting any network service.

With no argument the file given by --config is validated, or the
discovered files (<user config dir>/prism/config.yaml merged with
./.prism.yaml) when --config is not set. Unknown keys are reported
with their line number; values are checked through the same flag
parsing a real command would use. Exits non-zero on any problem.`,
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			explicit := g.configFile
			if len(args) == 1 {
				explicit = args[0]
			}
			src := defaultConfigSources(explicit)
			// Validation is about the file alone: environment variables
			// must not mask an invalid value in it.
			src.lookupEnv = func(string) (string, bool) { return "", false }
			if err := validateConfigFiles(cmd.Root(), src); err != nil {
				return err
			}
			files := configFileLayers(src)
			if len(files) == 0 {
				fmt.Fprintln(stdout, "no config file found; defaults apply")
				return nil
			}
			for _, layer := range files {
				fmt.Fprintf(stdout, "%s: ok\n", layer.path)
			}
			return nil
		},
	}
}

// validateConfigFiles checks every file src would read: YAML syntax,
// unknown keys (with line numbers), and value validity through the real
// flag-resolution path for each command section present.
func validateConfigFiles(root *cobra.Command, src configSources) error {
	paths := []string{src.userFile, src.projectFile}
	if src.explicit != "" {
		paths = []string{src.explicit}
	}
	var problems []string
	for _, path := range paths {
		if path == "" {
			continue
		}
		data, err := os.ReadFile(path)
		if err != nil {
			if src.explicit != "" || !os.IsNotExist(err) {
				problems = append(problems, fmt.Sprintf("%s: %v", path, err))
			}
			continue
		}
		var doc yaml.Node
		if err := yaml.Unmarshal(data, &doc); err != nil {
			problems = append(problems, fmt.Sprintf("%s: %v", path, err))
			continue
		}
		problems = append(problems, unknownConfigKeys(root, path, &doc)...)
	}
	if len(problems) > 0 {
		return fmt.Errorf("invalid config:\n  %s", strings.Join(problems, "\n  "))
	}

	// Value validity: resolve each command against the file(s) on a
	// fresh command tree, exactly as a real invocation would, so an
	// unparsable duration or an out-of-range port fails here too.
	fresh, _ := newRootCmdWithProfiler(io.Discard, io.Discard, nil)
	var walk func(cmd *cobra.Command) error
	walk = func(cmd *cobra.Command) error {
		if cmd != fresh {
			if _, err := applyConfigSourcesWithProvenance(cmd, src); err != nil {
				return fmt.Errorf("invalid config for %s: %w", commandSection(cmd), err)
			}
		}
		for _, sub := range cmd.Commands() {
			if err := walk(sub); err != nil {
				return err
			}
		}
		return nil
	}
	return walk(fresh)
}

// unknownConfigKeys walks the YAML mapping and reports keys that are
// neither a flag of the relevant command nor a command section, each
// with its line number.
func unknownConfigKeys(root *cobra.Command, path string, doc *yaml.Node) []string {
	if len(doc.Content) == 0 {
		return nil
	}
	top := doc.Content[0]
	if top.Kind != yaml.MappingNode {
		return []string{fmt.Sprintf("%s:%d: config file must be a mapping of keys to values", path, top.Line)}
	}
	var problems []string
	var walk func(cmd *cobra.Command, mapping *yaml.Node)
	walk = func(cmd *cobra.Command, mapping *yaml.Node) {
		known := knownConfigKeys(cmd)
		for i := 0; i+1 < len(mapping.Content); i += 2 {
			key, value := mapping.Content[i], mapping.Content[i+1]
			name := key.Value
			if sub := childCommand(cmd, name); sub != nil {
				if value.Kind != yaml.MappingNode {
					problems = append(problems, fmt.Sprintf(
						"%s:%d: section %q must be a mapping of flag names to values", path, key.Line, name))
					continue
				}
				walk(sub, value)
				continue
			}
			if !known[name] {
				problems = append(problems, fmt.Sprintf(
					"%s:%d: unknown key %q", path, key.Line, name))
			}
		}
	}
	walk(root, top)
	return problems
}

// knownConfigKeys is every key a command's section (or the top level, for
// the root) may set: its own flags plus the persistent flags it inherits,
// including secret sibling -file flags.
func knownConfigKeys(cmd *cobra.Command) map[string]bool {
	known := make(map[string]bool)
	add := func(flags *pflag.FlagSet) {
		flags.VisitAll(func(f *pflag.Flag) { known[f.Name] = true })
	}
	add(cmd.Flags())
	add(cmd.PersistentFlags())
	add(cmd.InheritedFlags())
	// Commands that register stream/sink flags lazily still accept the
	// secret flags and their -file siblings in config.
	main, files := secretFlagNames()
	for name := range main {
		known[name] = true
	}
	for name := range files {
		known[name] = true
	}
	known["help"] = false
	delete(known, "help")
	return known
}

func childCommand(cmd *cobra.Command, name string) *cobra.Command {
	for _, sub := range cmd.Commands() {
		if sub.Name() == name || sub.HasAlias(name) {
			return sub
		}
	}
	return nil
}
