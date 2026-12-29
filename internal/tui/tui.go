// Package tui is the terminal dashboard. It only reads job state from the
// sinks, so it works from any machine that can reach them.
package tui

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"

	"github.com/tupora/tp-archiver/internal/core"
)

// Row is the dashboard's view of one job.
type Row struct {
	Job   string
	Mode  string
	State core.State
	// Err is why the state could not be read; core.ErrNotFound means never run.
	Err error
}

// Status is the text shown in the status column.
func (r Row) Status() string {
	switch {
	case errors.Is(r.Err, core.ErrNotFound):
		return "never run"
	case r.Err != nil:
		return "unknown"
	default:
		return r.State.Status
	}
}

// Rate is the average rows per second of the latest run.
func (r Row) Rate() float64 {
	secs := r.State.UpdatedAt.Sub(r.State.StartedAt).Seconds()
	if secs <= 0 {
		return 0
	}
	return float64(r.State.RunRows) / secs
}

// Loader returns the current state of every job.
type Loader func(ctx context.Context) []Row

// Run shows the dashboard until the user quits.
func Run(ctx context.Context, load Loader, every time.Duration) error {
	_, err := tea.NewProgram(model{ctx: ctx, load: load, every: every},
		tea.WithAltScreen(), tea.WithContext(ctx)).Run()
	return err
}

type (
	rowsMsg []Row
	tickMsg struct{}
)

type model struct {
	ctx     context.Context
	load    Loader
	every   time.Duration
	rows    []Row
	loaded  bool
	loading bool
	cursor  int
}

func (m model) fetch() tea.Msg {
	ctx, cancel := context.WithTimeout(m.ctx, 15*time.Second)
	defer cancel()
	return rowsMsg(m.load(ctx))
}

func (m model) Init() tea.Cmd { return m.fetch }

func (m model) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case rowsMsg:
		m.rows, m.loaded, m.loading = msg, true, false
		m.cursor = max(0, min(m.cursor, len(m.rows)-1))
		return m, tea.Tick(m.every, func(time.Time) tea.Msg { return tickMsg{} })
	case tickMsg:
		m.loading = true
		return m, m.fetch
	case tea.KeyMsg:
		switch msg.String() {
		case "q", "esc", "ctrl+c":
			return m, tea.Quit
		case "up", "k":
			m.cursor = max(0, m.cursor-1)
		case "down", "j":
			m.cursor = max(0, min(m.cursor+1, len(m.rows)-1))
		}
	}
	return m, nil
}

var (
	bold   = lipgloss.NewStyle().Bold(true)
	faint  = lipgloss.NewStyle().Faint(true)
	colors = map[string]lipgloss.Style{
		core.StatusRunning:   lipgloss.NewStyle().Foreground(lipgloss.Color("4")),
		core.StatusCompleted: lipgloss.NewStyle().Foreground(lipgloss.Color("2")),
		core.StatusPartial:   lipgloss.NewStyle().Foreground(lipgloss.Color("3")),
		core.StatusFailed:    lipgloss.NewStyle().Foreground(lipgloss.Color("1")),
	}
)

const layout = "%-24s %-8s %-10s %12s %12s %10s"

func (m model) View() string {
	var b strings.Builder
	b.WriteString(bold.Render("tp-archiver") + "\n\n")
	if !m.loaded {
		b.WriteString("Loading job state...\n")
		return b.String()
	}
	b.WriteString("  " + faint.Render(fmt.Sprintf(layout, "JOB", "MODE", "STATUS", "THIS RUN", "TOTAL", "ROWS/S")) + "\n")
	for i, r := range m.rows {
		marker := "  "
		if i == m.cursor {
			marker = "> "
		}
		line := fmt.Sprintf(layout, r.Job, r.Mode, r.Status(),
			fmt.Sprint(r.State.RunRows), fmt.Sprint(r.State.Rows), fmt.Sprintf("%.0f", r.Rate()))
		b.WriteString(marker + colors[r.Status()].Render(line) + "\n")
	}
	if m.cursor < len(m.rows) {
		b.WriteString("\n" + detail(m.rows[m.cursor]))
	}
	b.WriteString("\n" + faint.Render("up/down select  q quit") + "\n")
	return b.String()
}

func detail(r Row) string {
	if errors.Is(r.Err, core.ErrNotFound) {
		return bold.Render(r.Job) + "\nThis job has not run yet.\n"
	}
	if r.Err != nil {
		return bold.Render(r.Job) + "\nCould not read state: " + r.Err.Error() + "\n"
	}
	s := r.State
	out := fmt.Sprintf("%s\nStarted   %s\nUpdated   %s\n",
		bold.Render(r.Job), s.StartedAt.Local().Format(time.DateTime), s.UpdatedAt.Local().Format(time.DateTime))
	if r.Mode != string(core.ModePurge) { // which writes no chunks
		out += fmt.Sprintf("Chunks    %d\n", s.NextSeq)
	}
	out += fmt.Sprintf("Deleted   %d\nCursor    %v\n", s.Deleted, s.Cursor)
	if s.LastError != "" {
		out += "Error     " + s.LastError + "\n"
	}
	return out
}
