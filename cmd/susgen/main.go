package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/charmbracelet/bubbles/list"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/ireoluwa12345/rssgen/package/provider"
	"github.com/joho/godotenv"
)

var discoveredCount int64
var savedCount int64

func main() {
	godotenv.Load()

	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "Error: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	envDatabaseURL := os.Getenv("DATABASE_URL")
	if envDatabaseURL == "" {
		return fmt.Errorf("DATABASE_URL environment variable is required")
	}

	folder := selectFolder()
	if folder == "" {
		fmt.Println("No folder selected, exiting.")
		return nil
	}

	concurrency := selectConcurrency()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigCh
		fmt.Println("\nShutting down...")
		cancel()
	}()

	fmt.Println("Connecting to database...")
	repo, err := provider.NewDatabaseRepository(envDatabaseURL)
	if err != nil {
		return fmt.Errorf("failed to connect to database: %w", err)
	}
	defer repo.Close()
	fmt.Println("Database connected")

	fmt.Printf("Parsing OPML from: %s\n", folder)

	parser := provider.NewOPMLDirectoryParser(folder)
	callbacks := &provider.ProgressCallbacks{
		OnDiscovered: func(url string) {
			atomic.AddInt64(&discoveredCount, 1)
		},
		OnSaved: func(url string) {
			atomic.AddInt64(&savedCount, 1)
		},
	}

	svc := provider.NewProviderService(parser, repo, concurrency).
		WithCallbacks(callbacks)

	startTime := time.Now()
	go printProgress(ctx)

	if err := svc.Run(ctx); err != nil {
		return fmt.Errorf("failed to run provider service: %w", err)
	}

	elapsed := time.Since(startTime)
	fmt.Printf("\n\nComplete!\n")
	fmt.Printf("   Discovered: %d URLs\n", atomic.LoadInt64(&discoveredCount))
	fmt.Printf("   Saved:      %d URLs\n", atomic.LoadInt64(&savedCount))
	fmt.Printf("   Duration:   %v\n", elapsed)

	return nil
}

type browserModel struct {
	currentPath string
	entries     []os.DirEntry
	list        list.Model
	selected    string
	quitting    bool
}

func (m browserModel) Init() tea.Cmd {
	return nil
}

func (m browserModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		m.list.SetWidth(msg.Width)
		return m, nil

	case tea.KeyMsg:
		switch msg.String() {
		case "enter":
			idx := m.list.Index()
			if idx >= 0 && idx < len(m.entries) {
				entry := m.entries[idx]
				if entry.IsDir() {
					newPath := filepath.Join(m.currentPath, entry.Name())
					return navigateTo(newPath)
				}
			}

		case "b":
			if m.currentPath != "./" {
				newPath := filepath.Dir(m.currentPath)
				if newPath == "." {
					newPath = "./"
				}
				return navigateTo(newPath)
			}

		case "d":
			idx := m.list.Index()
			if idx >= 0 && idx < len(m.entries) {
				entry := m.entries[idx]
				if entry.IsDir() {
					m.selected = filepath.Join(m.currentPath, entry.Name())
					m.quitting = true
					return m, tea.Quit
				}
			}

		case "q", "esc":
			m.quitting = true
			return m, tea.Quit
		}
	}

	var cmd tea.Cmd
	m.list, cmd = m.list.Update(msg)
	return m, cmd
}

func (m browserModel) View() string {
	return fmt.Sprintf(
		"%s\n\n%s",
		m.list.View(),
		"\x1b[90m↑/↓: navigate  \x1b[33menter\x1b[0m: open folder  \x1b[33md\x1b[0m: select this folder  \x1b[33mb\x1b[0m: go back  \x1b[33mq\x1b[0m: quit\x1b[0m",
	)
}

type navigateMsg struct {
	path string
}

func navigateTo(path string) (tea.Model, tea.Cmd) {
	entries, err := os.ReadDir(path)
	if err != nil {
		return nil, nil
	}

	items := make([]list.Item, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() && filepath.Ext(entry.Name()) != ".opml" {
			continue
		}
		items = append(items, fileItem{
			name:  entry.Name(),
			isDir: entry.IsDir(),
		})
	}

	m := list.New(items, list.NewDefaultDelegate(), 0, 0)
	m.Title = path

	return browserModel{
		currentPath: path,
		entries:     entries,
		list:        m,
	}, nil
}

type fileItem struct {
	name  string
	isDir bool
}

func (i fileItem) Title() string {
	if i.isDir {
		return "📁 " + i.name
	}
	return "📄 " + i.name
}

func (i fileItem) Description() string {
	if i.isDir {
		return "Directory"
	}
	return "OPML File"
}

func (i fileItem) FilterValue() string {
	return i.name
}

func selectFolder() string {
	startPath := "./"

	entries, err := os.ReadDir(startPath)
	if err != nil {
		fmt.Println("Error reading opml_files directory:", err)
		return "./"
	}

	items := make([]list.Item, 0, len(entries))
	for _, entry := range entries {
		if !entry.IsDir() && filepath.Ext(entry.Name()) != ".opml" {
			continue
		}
		items = append(items, fileItem{
			name:  entry.Name(),
			isDir: entry.IsDir(),
		})
	}

	m := list.New(items, list.NewDefaultDelegate(), 0, 0)
	m.Title = startPath

	model := browserModel{
		currentPath: startPath,
		entries:     entries,
		list:        m,
	}

	p := tea.NewProgram(model)
	res, err := p.Run()
	if err != nil {
		fmt.Println("Error:", err)
		return "./"
	}

	if m, ok := res.(browserModel); ok {
		if m.selected != "" {
			return m.selected
		}
	}

	return "./"
}

func selectConcurrency() int {
	options := []string{"1", "5", "10", "20"}
	items := make([]list.Item, len(options))
	for i, opt := range options {
		items[i] = itemStr{title: opt}
	}

	m := list.New(items, list.NewDefaultDelegate(), 0, 0)
	m.Title = "Select concurrency:"

	impl := concurrencyModel{list: m}

	p := tea.NewProgram(impl)
	res, err := p.Run()
	if err != nil {
		return 5
	}

	if lm, ok := res.(concurrencyModel); ok {
		c, _ := strconv.Atoi(options[lm.selected])
		if c > 0 {
			return c
		}
	}

	return 5
}

type concurrencyModel struct {
	list     list.Model
	selected int
}

func (m concurrencyModel) Init() tea.Cmd {
	return nil
}

func (m concurrencyModel) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.KeyMsg:
		switch msg.String() {
		case "enter":
			m.selected = m.list.Index()
			return m, tea.Quit
		}
	case tea.WindowSizeMsg:
		m.list.SetWidth(msg.Width)
		return m, nil
	}

	var cmd tea.Cmd
	m.list, cmd = m.list.Update(msg)
	return m, cmd
}

func (m concurrencyModel) View() string {
	return m.list.View()
}

type itemStr struct {
	title string
}

func (i itemStr) Title() string       { return i.title }
func (i itemStr) Description() string { return "" }
func (i itemStr) FilterValue() string { return i.title }

func printProgress(ctx context.Context) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			fmt.Printf("\rDiscovered: %d | Saved: %d",
				atomic.LoadInt64(&discoveredCount),
				atomic.LoadInt64(&savedCount),
			)
		}
	}
}
