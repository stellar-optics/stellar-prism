package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/spf13/cobra"
	"github.com/spf13/cobra/doc"
	"github.com/spf13/pflag"
)

const (
	generatedCommandsBegin = "<!-- BEGIN GENERATED COMMANDS -->"
	generatedCommandsEnd   = "<!-- END GENERATED COMMANDS -->"
)

// newGendocsCmd builds `prism gendocs <man|markdown>`.
//
// The command lives in package main because it is a build/release helper, not
// part of the streaming CLI surface. main attaches it to the root command so
// it appears in --help and in generated completion scripts, but internal/cli
// does not need to depend on cobra/doc.
func newGendocsCmd(stdout, stderr io.Writer) *cobra.Command {
	var dir string

	cmd := &cobra.Command{
		Use:   "gendocs [man|markdown]",
		Short: "Generate man pages or Markdown command reference",
		Long: `Generate reference documentation for every prism command.

"markdown" writes one .md file per command into --dir, suitable for a static
site, and updates command_reference.md between its generated markers. "man"
writes one roff man page per command, suitable for installation under
/usr/share/man/man1.`,
		Example: `  prism gendocs markdown --dir docs/reference
  prism gendocs man --dir docs/man`,
		Args:      cobra.MatchAll(cobra.ExactArgs(1), cobra.OnlyValidArgs),
		ValidArgs: []string{"man", "markdown"},
		ValidArgsFunction: func(cmd *cobra.Command, args []string, toComplete string) ([]string, cobra.ShellCompDirective) {
			return []string{"man", "markdown"}, cobra.ShellCompDirectiveNoFileComp
		},
		DisableFlagsInUseLine: true,
		RunE: func(cmd *cobra.Command, args []string) error {
			if dir == "" {
				return fmt.Errorf("--dir must not be empty")
			}
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return fmt.Errorf("creating output directory %s: %w", dir, err)
			}

			root := cmd.Root()
			// A generated timestamp makes every run dirty in version control.
			// Disabling the tag keeps the output reproducible.
			root.DisableAutoGenTag = true

			switch args[0] {
			case "markdown":
				if err := doc.GenMarkdownTree(root, dir); err != nil {
					return fmt.Errorf("generating Markdown docs: %w", err)
				}
				if err := writeCombinedReference(root, dir); err != nil {
					return err
				}
			case "man":
				header := &doc.GenManHeader{
					Title:   "PRISM",
					Section: "1",
					Source:  "prism",
					Manual:  "prism manual",
				}
				if err := doc.GenManTree(root, header, dir); err != nil {
					return fmt.Errorf("generating man pages: %w", err)
				}
			default:
				// Unreachable: OnlyValidArgs rejects anything else before RunE.
				return fmt.Errorf("unsupported documentation format %q", args[0])
			}

			_, err := fmt.Fprintf(stdout, "prism: wrote %s documentation to %s\n", args[0], dir)
			if err != nil {
				return fmt.Errorf("writing status: %w", err)
			}
			return nil
		},
	}

	cmd.Flags().StringVar(&dir, "dir", "docs", "directory to write generated documentation into")
	cmd.SetOut(stdout)
	cmd.SetErr(stderr)
	return cmd
}

// writeCombinedReference updates command_reference.md in dir. When the file
// already exists with generated markers, only the marked region is replaced,
// so hand-written guidance around it survives regeneration. Otherwise a
// generated-only file is written.
func writeCombinedReference(root *cobra.Command, dir string) error {
	generated := renderCombinedReference(root)
	path := filepath.Join(dir, "command_reference.md")

	if data, err := os.ReadFile(path); err == nil {
		text := string(data)
		start := strings.Index(text, generatedCommandsBegin)
		end := strings.Index(text, generatedCommandsEnd)
		if start >= 0 && end > start {
			out := text[:start] + generated + text[end+len(generatedCommandsEnd):]
			if err := os.WriteFile(path, []byte(out), 0o644); err != nil {
				return fmt.Errorf("writing command_reference.md: %w", err)
			}
			return nil
		}
	}

	fallback := "# prism command reference\n\n" + generated + "\n"
	if err := os.WriteFile(path, []byte(fallback), 0o644); err != nil {
		return fmt.Errorf("writing command_reference.md: %w", err)
	}
	return nil
}

func renderCombinedReference(root *cobra.Command) string {
	var b strings.Builder
	b.WriteString(generatedCommandsBegin)
	b.WriteString("\n")
	b.WriteString("## Global flags\n\n")
	b.WriteString("Accepted by every command.\n\n")
	writeFlagTable(&b, collectFlags(root.PersistentFlags()))
	b.WriteString("\n## Commands\n")

	children := append([]*cobra.Command(nil), root.Commands()...)
	sort.Slice(children, func(i, j int) bool { return children[i].Name() < children[j].Name() })
	for _, child := range children {
		if child.Name() == "help" {
			continue
		}
		writeCommandSection(&b, child, 3)
	}
	b.WriteString(generatedCommandsEnd)
	return b.String()
}

func writeCommandSection(b *strings.Builder, cmd *cobra.Command, level int) {
	heading := strings.Repeat("#", level)
	fmt.Fprintf(b, "\n%s %s\n\n", heading, cmd.CommandPath())

	description := strings.TrimSpace(cmd.Long)
	if description == "" {
		description = strings.TrimSpace(cmd.Short)
	}
	if description != "" {
		b.WriteString(sanitizeDocText(description))
		b.WriteString("\n\n")
	}

	b.WriteString("```text\n")
	b.WriteString(sanitizeDocText(cmd.UseLine()))
	b.WriteString("\n```\n")

	sorted := sortedFlags(cmd)
	if len(sorted) > 0 {
		b.WriteString("\n| Flag | Type | Default | Description |\n|---|---|---|---|\n")
		for _, f := range sorted {
			fmt.Fprintf(b, "| `--%s` | %s | %s | %s |\n",
				f.Name, f.Value.Type(), flagDefaultCell(f), escapeMarkdownCell(sanitizeDocText(f.Usage)))
		}
	}

	if ex := strings.TrimSpace(cmd.Example); ex != "" {
		b.WriteString("\n```console\n")
		b.WriteString(sanitizeDocText(strings.TrimRight(ex, "\n")))
		b.WriteString("\n```\n")
	}

	children := append([]*cobra.Command(nil), cmd.Commands()...)
	sort.Slice(children, func(i, j int) bool { return children[i].Name() < children[j].Name() })
	for _, child := range children {
		if child.Name() == "help" {
			continue
		}
		writeCommandSection(b, child, level+1)
	}
}

func collectFlags(fs *pflag.FlagSet) []*pflag.Flag {
	var out []*pflag.Flag
	fs.VisitAll(func(f *pflag.Flag) { out = append(out, f) })
	return out
}

func sortedFlags(cmd *cobra.Command) []*pflag.Flag {
	byName := map[string]*pflag.Flag{}
	add := func(fs *pflag.FlagSet) {
		fs.VisitAll(func(f *pflag.Flag) {
			if f.Name == "help" {
				return
			}
			byName[f.Name] = f
		})
	}
	add(cmd.Flags())
	add(cmd.PersistentFlags())
	names := make([]string, 0, len(byName))
	for name := range byName {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]*pflag.Flag, 0, len(names))
	for _, name := range names {
		out = append(out, byName[name])
	}
	return out
}

func writeFlagTable(b *strings.Builder, flags []*pflag.Flag) {
	if len(flags) == 0 {
		b.WriteString("This command has no flags of its own.\n")
		return
	}
	sorted := append([]*pflag.Flag(nil), flags...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })
	b.WriteString("| Flag | Type | Default | Description |\n|---|---|---|---|\n")
	for _, f := range sorted {
		if f.Name == "help" {
			continue
		}
		fmt.Fprintf(b, "| `--%s` | %s | %s | %s |\n",
			f.Name, f.Value.Type(), flagDefaultCell(f), escapeMarkdownCell(sanitizeDocText(f.Usage)))
	}
}

func flagDefaultCell(f *pflag.Flag) string {
	d := f.DefValue
	if d == "" || d == "false" || d == "0" || d == "0s" || d == "[]" {
		return "—"
	}
	return "`" + escapeMarkdownCell(d) + "`"
}

func escapeMarkdownCell(s string) string {
	s = strings.ReplaceAll(s, "|", "\\|")
	s = strings.ReplaceAll(s, "\r\n", " ")
	s = strings.ReplaceAll(s, "\n", " ")
	return s
}

// sanitizeDocText keeps generated output independent of the machine that ran
// the generator. In particular the config flag help mentions the user config
// directory by placeholder, and an expanded local path must never leak in.
func sanitizeDocText(s string) string {
	if dir, err := os.UserConfigDir(); err == nil && dir != "" {
		s = strings.ReplaceAll(s, dir, "<user config dir>")
		s = strings.ReplaceAll(s, filepath.ToSlash(dir), "<user config dir>")
	}
	return s
}
