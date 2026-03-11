package provider

import (
	"context"
	"database/sql"
	"encoding/xml"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	_ "github.com/lib/pq"
)

type URLProvider interface {
	Discover(ctx context.Context) (urlCh <-chan string, errCh <-chan error)
}

type OPML struct {
	Body Body `xml:"body"`
}

type Body struct {
	Outlines []Outline `xml:"outline"`
}

type Outline struct {
	XMLName     xml.Name  `xml:"outline"`
	Text        string    `xml:"text,attr"`
	Title       string    `xml:"title,attr"`
	Type        string    `xml:"type,attr"`
	XMLURL      string    `xml:"xmlUrl,attr"`
	HTMLURL     string    `xml:"htmlUrl,attr"`
	Description string    `xml:"description,attr"`
	Outlines    []Outline `xml:"outline"`
}

type OPMLParser struct {
	filePath string
}

func NewOPMLParser(filePath string) *OPMLParser {
	return &OPMLParser{filePath: filePath}
}

func (p *OPMLParser) Discover(ctx context.Context) (<-chan string, <-chan error) {
	urlCh := make(chan string, 100)
	errCh := make(chan error, 1)

	go func() {
		defer close(urlCh)
		defer close(errCh)

		file, err := os.Open(p.filePath)
		if err != nil {
			errCh <- fmt.Errorf("failed to open OPML file: %w", err)
			return
		}
		defer file.Close()

		decoder := xml.NewDecoder(file)
		var opml OPML
		if err := decoder.Decode(&opml); err != nil {
			return
		}

		urls := flattenOutlines(opml.Body.Outlines)
		for _, url := range urls {
			select {
			case <-ctx.Done():
				return
			case urlCh <- url:
			}
		}
	}()

	return urlCh, errCh
}

func flattenOutlines(outlines []Outline) []string {
	var urls []string
	for _, outline := range outlines {
		if outline.XMLURL != "" {
			urls = append(urls, outline.XMLURL)
		}
		if len(outline.Outlines) > 0 {
			urls = append(urls, flattenOutlines(outline.Outlines)...)
		}
	}
	return urls
}

type OPMLDirectoryParser struct {
	directoryPath string
}

func NewOPMLDirectoryParser(directoryPath string) *OPMLDirectoryParser {
	return &OPMLDirectoryParser{directoryPath: directoryPath}
}

func (p *OPMLDirectoryParser) Discover(ctx context.Context) (<-chan string, <-chan error) {
	urlCh := make(chan string, 100)
	errCh := make(chan error, 1)

	go func() {
		defer close(urlCh)
		defer close(errCh)

		err := filepath.WalkDir(p.directoryPath, func(path string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}

			if d.IsDir() || !strings.HasSuffix(d.Name(), ".opml") {
				return nil
			}

			select {
			case <-ctx.Done():
				return filepath.SkipAll
			default:
			}

			parser := NewOPMLParser(path)
			urls, parseErrs := parser.Discover(ctx)

			for {
				select {
				case <-ctx.Done():
					return filepath.SkipAll
				case url, ok := <-urls:
					if !ok {
						return nil
					}
					urlCh <- url
				case err, ok := <-parseErrs:
					if ok {
						errCh <- err
					}
				}
			}
		})

		if err != nil {
			errCh <- fmt.Errorf("failed to walk directory: %w", err)
		}
	}()

	return urlCh, errCh
}

type DatabaseRepository struct {
	db *sql.DB
	mu sync.Mutex
}

func NewDatabaseRepository(connStr string) (*DatabaseRepository, error) {
	db, err := sql.Open("postgres", connStr)
	if err != nil {
		return nil, fmt.Errorf("failed to open database: %w", err)
	}

	if err := db.Ping(); err != nil {
		return nil, fmt.Errorf("failed to ping database: %w", err)
	}

	repo := &DatabaseRepository{db: db}

	if err := repo.createTableIfNotExists(); err != nil {
		return nil, err
	}

	return repo, nil
}

func (r *DatabaseRepository) createTableIfNotExists() error {
	query := `
		CREATE TABLE IF NOT EXISTS source_urls (
			id SERIAL PRIMARY KEY,
			url TEXT UNIQUE NOT NULL,
			created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
		);
		CREATE INDEX IF NOT EXISTS idx_source_urls_url ON source_urls(url);
	`
	_, err := r.db.Exec(query)
	if err != nil {
		return fmt.Errorf("failed to create table: %w", err)
	}
	return nil
}

func (r *DatabaseRepository) SaveURL(ctx context.Context, url string) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	query := `
		INSERT INTO source_urls (url)
		VALUES ($1)
		ON CONFLICT (url) DO NOTHING
	`
	_, err := r.db.ExecContext(ctx, query, url)
	if err != nil {
		return fmt.Errorf("failed to insert URL: %w", err)
	}
	return nil
}

func (r *DatabaseRepository) Close() error {
	return r.db.Close()
}

type ProgressCallbacks struct {
	OnDiscovered func(url string)
	OnSaved      func(url string)
}

type ProviderService struct {
	parser      URLProvider
	repo        *DatabaseRepository
	concurrency int
	callbacks   *ProgressCallbacks
}

func NewProviderService(parser URLProvider, repo *DatabaseRepository, concurrency int) *ProviderService {
	if concurrency <= 0 {
		concurrency = 5
	}
	return &ProviderService{
		parser:      parser,
		repo:        repo,
		concurrency: concurrency,
	}
}

func (s *ProviderService) WithCallbacks(callbacks *ProgressCallbacks) *ProviderService {
	s.callbacks = callbacks
	return s
}

func (s *ProviderService) Run(ctx context.Context) error {
	urls, errCh := s.parser.Discover(ctx)

	var wg sync.WaitGroup
	urlQueue := make(chan string, s.concurrency*10)

	for i := 0; i < s.concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for url := range urlQueue {
				select {
				case <-ctx.Done():
					return
				default:
					if err := s.repo.SaveURL(ctx, url); err != nil {
						select {
						case <-ctx.Done():
							return
						default:
						}
					}
					if s.callbacks != nil && s.callbacks.OnSaved != nil {
						s.callbacks.OnSaved(url)
					}
				}
			}
		}()
	}

	go func() {
		for url := range urls {
			select {
			case <-ctx.Done():
			case urlQueue <- url:
				if s.callbacks != nil && s.callbacks.OnDiscovered != nil {
					s.callbacks.OnDiscovered(url)
				}
			}
		}
		close(urlQueue)
	}()

	go func() {
		wg.Wait()
	}()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case err, ok := <-errCh:
		if ok && err != nil {
			return err
		}
	}

	return nil
}

type AtomicCounter struct {
	count int64
}

func (c *AtomicCounter) Inc() {
	atomic.AddInt64(&c.count, 1)
}

func (c *AtomicCounter) Load() int64 {
	return atomic.LoadInt64(&c.count)
}
