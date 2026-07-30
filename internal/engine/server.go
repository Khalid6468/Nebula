package engine

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/Khalid6468/nebulastore/internal/observe"
	"github.com/Khalid6468/nebulastore/internal/parser"
	"github.com/Khalid6468/nebulastore/internal/table"
)

const DefaultDatabase = "defaultdb"

var dbNameRe = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]*$`)

// Server manages a data root containing multiple databases.
//
//	<root>/
//	  defaultdb/{nebulastore.db,nebulastore.wal}
//	  otherdb/...
type Server struct {
	Root        string
	PoolSize    int
	Current     *DB
	CurrentName string
	Obs         *observe.Session
}

func OpenServer(root string, poolSize int) (*Server, error) {
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	s := &Server{Root: root, PoolSize: poolSize, Obs: observe.NewSession()}
	if err := s.ensureDatabase(DefaultDatabase); err != nil {
		return nil, err
	}
	if err := s.Use(DefaultDatabase); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Server) Close() error {
	if s.Current == nil {
		return nil
	}
	err := s.Current.Close()
	s.Current = nil
	s.CurrentName = ""
	return err
}

func (s *Server) dbPath(name string) string {
	return filepath.Join(s.Root, name)
}

func validateDBName(name string) error {
	if name == "" || !dbNameRe.MatchString(name) {
		return fmt.Errorf("invalid database name %q", name)
	}
	return nil
}

func (s *Server) ensureDatabase(name string) error {
	if err := validateDBName(name); err != nil {
		return err
	}
	path := s.dbPath(name)
	if _, err := os.Stat(filepath.Join(path, "nebulastore.db")); err == nil {
		return nil
	}
	db, err := OpenWithObserve(path, s.PoolSize, s.Obs)
	if err != nil {
		return err
	}
	return db.Close()
}

func (s *Server) CreateDatabase(name string) error {
	if err := validateDBName(name); err != nil {
		return err
	}
	path := s.dbPath(name)
	if _, err := os.Stat(filepath.Join(path, "nebulastore.db")); err == nil {
		return fmt.Errorf("database %q already exists", name)
	}
	db, err := OpenWithObserve(path, s.PoolSize, s.Obs)
	if err != nil {
		return err
	}
	return db.Close()
}

func (s *Server) DropDatabase(name string) error {
	if err := validateDBName(name); err != nil {
		return err
	}
	if name == s.CurrentName {
		return fmt.Errorf("cannot drop currently open database %q; USE another database first", name)
	}
	path := s.dbPath(name)
	if _, err := os.Stat(filepath.Join(path, "nebulastore.db")); err != nil {
		return fmt.Errorf("database %q does not exist", name)
	}
	return os.RemoveAll(path)
}

func (s *Server) Use(name string) error {
	if err := validateDBName(name); err != nil {
		return err
	}
	path := s.dbPath(name)
	if _, err := os.Stat(filepath.Join(path, "nebulastore.db")); err != nil {
		return fmt.Errorf("database %q does not exist", name)
	}
	db, err := OpenWithObserve(path, s.PoolSize, s.Obs)
	if err != nil {
		return err
	}
	old := s.Current
	s.Current = db
	s.CurrentName = name
	s.Obs.SetDB(name)
	if old != nil {
		_ = old.Close()
	}
	return nil
}

func (s *Server) ListDatabases() ([]string, error) {
	entries, err := os.ReadDir(s.Root)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range entries {
		if !e.IsDir() || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		name := e.Name()
		if _, err := os.Stat(filepath.Join(s.dbPath(name), "nebulastore.db")); err == nil {
			out = append(out, name)
		}
	}
	return out, nil
}

// Exec handles server-level commands, then delegates to the current database.
func (s *Server) Exec(sql string) (*Result, error) {
	tree, err := parser.Parse(sql)
	if err != nil {
		return nil, err
	}
	switch n := tree.(type) {
	case *parser.CreateDatabaseStmt:
		if err := s.CreateDatabase(n.Name); err != nil {
			return nil, err
		}
		return &Result{Message: fmt.Sprintf("CREATE DATABASE %s", n.Name)}, nil
	case *parser.DropDatabaseStmt:
		if err := s.DropDatabase(n.Name); err != nil {
			return nil, err
		}
		return &Result{Message: fmt.Sprintf("DROP DATABASE %s", n.Name)}, nil
	case *parser.UseDatabaseStmt:
		if s.Current != nil && s.Current.active != nil {
			return nil, fmt.Errorf("cannot USE while a transaction is open; COMMIT or ABORT first")
		}
		if err := s.Use(n.Name); err != nil {
			return nil, err
		}
		return &Result{Message: fmt.Sprintf("USE %s", n.Name)}, nil
	case *parser.ShowDatabasesStmt:
		names, err := s.ListDatabases()
		if err != nil {
			return nil, err
		}
		res := &Result{Columns: []string{"database"}, Message: fmt.Sprintf("%d rows", len(names))}
		for _, name := range names {
			label := name
			if name == s.CurrentName {
				label = name + " (current)"
			}
			res.Rows = append(res.Rows, []table.Value{table.StringValue(label)})
		}
		return res, nil
	case *parser.SetStmt, *parser.ShowTraceStmt, *parser.ShowStatsStmt,
		*parser.ShowBufferPoolStmt, *parser.ShowPageTableStmt,
		*parser.ShowTransactionsStmt, *parser.ShowLocksStmt, *parser.ShowPageStmt,
		*parser.ShowBTreeStmt, *parser.ShowWALStmt, *parser.ShowCheckpointStmt:
		// Session / introspection; handle on current DB.
		if s.Current == nil {
			return nil, fmt.Errorf("no database selected")
		}
		return s.Current.ExecTree(tree)
	}
	if s.Current == nil {
		return nil, fmt.Errorf("no database selected")
	}
	return s.Current.ExecTree(tree)
}
