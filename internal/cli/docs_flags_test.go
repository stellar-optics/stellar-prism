package cli

import (
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/spf13/cobra"
	"github.com/spf13/pflag"
)

// nonPrismFlags lists documented flags that belong to another tool or are
// explicitly described as not being prism flags. Keep this list small: a flag
// prism does not register should normally be fixed in the docs.
var nonPrismFlags = map[string]string{
	// Flags of other tools shown in documented examples (docker, gcloud,
	// stellar CLI). Add a commented entry only when an example really needs
	// the other tool's flag.

	// Registered by `prism gendocs` in cmd/prism, which is outside the
	// internal/cli command tree this test walks.
	"dir": "prism gendocs --dir (cmd/prism/gendocs.go)",
}

// documentedNotFlags lists tokens that docs explicitly describe as absent,
// for example a "this is not a flag" table. Keep entries commented with the
// file that explains them.
var documentedNotFlags = map[string]string{}

func registeredFlags(root *cobra.Command) map[string]bool {
	flags := map[string]bool{}
	var walk func(*cobra.Command)
	walk = func(cmd *cobra.Command) {
		cmd.Flags().VisitAll(func(f *pflag.Flag) { flags[f.Name] = true })
		cmd.PersistentFlags().VisitAll(func(f *pflag.Flag) { flags[f.Name] = true })
		for _, child := range cmd.Commands() {
			walk(child)
		}
	}
	walk(root)
	// Cobra adds --help when help is requested, and pflag's shorthand does not
	// need to be registered separately.
	flags["help"] = true
	return flags
}

var (
	backslashContinuation = regexp.MustCompile(`\\\s*$`)
	flagToken             = regexp.MustCompile(`--([a-zA-Z0-9][a-zA-Z0-9-]*)`)
	inlineCode            = regexp.MustCompile("`([^`]+)`")
)

// extractPrismCommands finds prism command lines in markdown text. Fenced
// code blocks are scanned line by line (joining backslash continuations);
// inline code spans are scanned when they contain a prism invocation.
func extractPrismCommands(markdown string) []string {
	var commands []string
	var inFence bool
	var fence string
	var pending string

	lines := strings.Split(markdown, "\n")
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "```") || strings.HasPrefix(trimmed, "~~~") {
			mark := trimmed[:3]
			if !inFence {
				inFence = true
				fence = mark
			} else if mark == fence {
				inFence = false
			}
			pending = ""
			continue
		}
		if inFence {
			if pending != "" {
				line = pending + " " + strings.TrimSpace(line)
				pending = ""
			}
			if backslashContinuation.MatchString(line) {
				pending = backslashContinuation.ReplaceAllString(line, "")
				continue
			}
			commands = appendIfPrism(commands, line)
			continue
		}
		for _, match := range inlineCode.FindAllStringSubmatch(line, -1) {
			commands = appendIfPrism(commands, match[1])
		}
	}
	if pending != "" {
		commands = appendIfPrism(commands, pending)
	}
	return commands
}

var prismCommandStart = regexp.MustCompile(`^(?:[A-Za-z_][A-Za-z0-9_]*=\S+\s+)*prism(?:\s|$)`)

func appendIfPrism(commands []string, line string) []string {
	trimmed := strings.TrimSpace(line)
	if trimmed == "" {
		return commands
	}
	// Strip a shell prompt. A prism command must be at the start of the
	// command (after optional environment assignments) or directly after a
	// shell pipe; a word like "prism" that is merely an argument to gcloud
	// must not pull that tool's flags into the scan.
	trimmed = strings.TrimPrefix(trimmed, "$ ")
	rest := ""
	if prismCommandStart.MatchString(trimmed) {
		rest = trimmed
	} else if idx := strings.LastIndex(trimmed, "| prism "); idx >= 0 {
		rest = trimmed[idx+2:]
	} else if idx := strings.LastIndex(trimmed, "| prism\t"); idx >= 0 {
		rest = trimmed[idx+2:]
	} else {
		return commands
	}
	// Stop at the next shell pipeline separator so flags of jq or grep are
	// not treated as prism flags.
	if idx := strings.Index(rest, "|"); idx >= 0 {
		rest = rest[:idx]
	}
	if idx := strings.Index(rest, ";"); idx >= 0 {
		rest = rest[:idx]
	}
	return append(commands, rest)
}

func unknownPrismFlags(commands []string, registered map[string]bool) []string {
	seen := map[string]bool{}
	var unknown []string
	for _, command := range commands {
		for _, match := range flagToken.FindAllStringSubmatch(command, -1) {
			name := match[1]
			if registered[name] || seen[name] || nonPrismFlags[name] != "" || documentedNotFlags[name] != "" {
				continue
			}
			seen[name] = true
			unknown = append(unknown, name)
		}
	}
	return unknown
}

func TestDocumentedPrismFlagsAreRegistered(t *testing.T) {
	root, _ := newRootCmdWithProfiler(io.Discard, io.Discard, nil)
	registered := registeredFlags(root)

	// Collect all command Example strings, including subcommands.
	var commands []string
	var walk func(*cobra.Command)
	walk = func(cmd *cobra.Command) {
		if cmd.Example != "" {
			commands = append(commands, extractPrismCommands(cmd.Example)...)
		}
		for _, child := range cmd.Commands() {
			walk(child)
		}
	}
	walk(root)

	// Scan README.md and every Markdown file under docs/.
	repoRoot := filepath.Join("..", "..")
	paths := []string{filepath.Join(repoRoot, "README.md")}
	err := filepath.WalkDir(filepath.Join(repoRoot, "docs"), func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() && strings.HasSuffix(path, ".md") {
			paths = append(paths, path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walking docs: %v", err)
	}

	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		commands = append(commands, extractPrismCommands(string(data))...)
	}

	unknown := unknownPrismFlags(commands, registered)
	if len(unknown) == 0 {
		return
	}
	t.Errorf("docs or command examples mention flags prism does not register:\n  --%s", strings.Join(unknown, "\n  --"))
}
