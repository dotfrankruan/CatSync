package cli

import (
	"flag"
	"fmt"
	"io"
	"sort"
	"strings"
)

// completionCommands lists the user-facing commands offered by completion.
var completionCommands = []string{
	"completion", "copy", "daemon", "doctor", "help", "plan", "resume", "status", "sync", "version",
}

// completionFlagNames returns the sorted flag names accepted by the transfer
// commands, derived from the real flag set so completions cannot drift.
func completionFlagNames() []string {
	fs := flag.NewFlagSet("completion", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	opts := defaultOptions()
	opts.bindSharedFlags(fs)
	var names []string
	fs.VisitAll(func(f *flag.Flag) { names = append(names, f.Name) })
	sort.Strings(names)
	return names
}

// runCompletionCommand prints a shell completion script to stdout.
func runCompletionCommand(args []string, stdout, stderr io.Writer) int {
	if len(args) == 1 && (args[0] == "-h" || args[0] == "--help") {
		fmt.Fprint(stdout, completionUsage)
		return ExitOK
	}
	if len(args) != 1 {
		fmt.Fprintf(stderr, "catsync: completion: want exactly one shell (bash, zsh, or fish), got %d arguments\n\n", len(args))
		fmt.Fprint(stderr, completionUsage)
		return ExitUsage
	}
	flags := completionFlagNames()
	cmds := strings.Join(completionCommands, " ")
	switch args[0] {
	case "bash":
		var long []string
		for _, n := range flags {
			long = append(long, "--"+n)
		}
		fmt.Fprintf(stdout, `# bash completion for catsync
_catsync() {
    local cur="${COMP_WORDS[COMP_CWORD]}"
    if [ "$COMP_CWORD" -eq 1 ]; then
        COMPREPLY=($(compgen -W "%s" -- "$cur"))
        return
    fi
    case "$cur" in
        -*) COMPREPLY=($(compgen -W "%s" -- "$cur")) ;;
        *) COMPREPLY=($(compgen -f -- "$cur")) ;;
    esac
}
complete -o default -F _catsync catsync
`, cmds, strings.Join(long, " "))
	case "zsh":
		fmt.Fprintf(stdout, "#compdef catsync\n_catsync() {\n    local -a cmds opts\n    cmds=(%s)\n    opts=(", cmds)
		for i, n := range flags {
			if i > 0 {
				fmt.Fprint(stdout, " ")
			}
			fmt.Fprintf(stdout, "--%s", n)
		}
		fmt.Fprint(stdout, `)
    if (( CURRENT == 2 )); then
        compadd -a cmds
    elif [[ $words[CURRENT] == -* ]]; then
        compadd -a opts
    else
        _files
    fi
}
compdef _catsync catsync
`)
	case "fish":
		fmt.Fprintln(stdout, "# fish completion for catsync")
		fmt.Fprintf(stdout, "complete -c catsync -f -n '__fish_use_subcommand' -a '%s'\n", cmds)
		for _, n := range flags {
			fmt.Fprintf(stdout, "complete -c catsync -l %s\n", n)
		}
	default:
		fmt.Fprintf(stderr, "catsync: completion: unsupported shell %q: want bash, zsh, or fish\n", args[0])
		return ExitUsage
	}
	return ExitOK
}

const completionUsage = `Usage: catsync completion bash|zsh|fish

Print a shell completion script to standard output. Examples:

  source <(catsync completion bash)
  catsync completion zsh > "${fpath[1]}/_catsync"
  catsync completion fish > ~/.config/fish/completions/catsync.fish
`
