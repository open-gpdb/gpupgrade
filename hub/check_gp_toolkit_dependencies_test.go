// Copyright (c) 2026
// SPDX-License-Identifier: Apache-2.0

package hub

import (
	"database/sql"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/blang/semver/v4"

	"github.com/greenplum-db/gpupgrade/greenplum"
	"github.com/greenplum-db/gpupgrade/step"
	"github.com/greenplum-db/gpupgrade/utils"
	"github.com/greenplum-db/gpupgrade/utils/errorlist"
)

const toolkitDatabasesQuery = `SELECT datname FROM pg_database WHERE datallowconn AND datname != 'template0';`

func toolkitMock(t *testing.T) (*sql.DB, sqlmock.Sqlmock) {
	t.Helper()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Error(err)
		}
		_ = db.Close()
	})
	return db, mock
}

func toolkitEmptyDependencies(mock sqlmock.Sqlmock) {
	mock.ExpectQuery(gpToolkitDependenciesSQL).
		WillReturnRows(sqlmock.NewRows([]string{"dependent", "referenced"})).RowsWillBeClosed()
}

func toolkitEmptyWarnings(mock sqlmock.Sqlmock) {
	mock.ExpectQuery(gpToolkitPossibleReferencesSQL).
		WillReturnRows(sqlmock.NewRows([]string{"function"})).RowsWillBeClosed()
}

func toolkitOpener(t *testing.T, names []string, databases ...*sql.DB) func(string) *sql.DB {
	t.Helper()
	var opened []string
	t.Cleanup(func() {
		if !reflect.DeepEqual(opened, names) {
			t.Errorf("opened databases %q, want %q", opened, names)
		}
	})
	return func(name string) *sql.DB {
		i := len(opened)
		opened = append(opened, name)
		if i >= len(databases) {
			t.Fatalf("unexpected database open: %q", name)
		}
		return databases[i]
	}
}

func TestCheckGpToolkitDependenciesScope(t *testing.T) {
	for _, tc := range []struct {
		name          string
		sourceMajor   uint64
		sourceProduct greenplum.Product
		targetProduct greenplum.Product
	}{
		{"GP5 to GP6", 5, greenplum.ProductGreenplum, greenplum.ProductGreenplum},
		{"GP5 to Cloudberry", 5, greenplum.ProductGreenplum, greenplum.ProductCloudberry},
		{"GP6 to GP7", 6, greenplum.ProductGreenplum, greenplum.ProductGreenplum},
		{"Cloudberry source", 6, greenplum.ProductCloudberry, greenplum.ProductCloudberry},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// No coordinator is configured: attempting to construct a connection
			// would fail, so success also verifies that out-of-scope checks do no I/O.
			source := &greenplum.Cluster{Version: semver.Version{Major: tc.sourceMajor}, Product: tc.sourceProduct}
			target := &greenplum.Cluster{Product: tc.targetProduct}
			streams := &step.BufferedStreams{}
			if err := CheckGpToolkitDependencies(streams, source, target); err != nil {
				t.Fatal(err)
			}
			if streams.StdoutBuf.Len()+streams.StderrBuf.Len() != 0 {
				t.Fatal("out-of-scope check wrote output")
			}
		})
	}
}

func TestCheckGpToolkitDependenciesChecksEveryDatabaseInOrder(t *testing.T) {
	const oddName = `odd /?#%'"\\db`
	list, mock := toolkitMock(t)
	mock.ExpectQuery(toolkitDatabasesQuery).WillReturnRows(sqlmock.NewRows([]string{"datname"}).
		AddRow("z").AddRow("template1").AddRow(oddName).AddRow("a")).RowsWillBeClosed()
	mock.ExpectClose()
	dbs := []*sql.DB{list}
	for range []string{"a", oddName, "template1", "z"} {
		db, mock := toolkitMock(t)
		toolkitEmptyDependencies(mock)
		toolkitEmptyWarnings(mock)
		mock.ExpectClose()
		dbs = append(dbs, db)
	}
	streams := &step.BufferedStreams{}
	err := checkGpToolkitDependencies(streams, toolkitOpener(t,
		[]string{"template1", "a", oddName, "template1", "z"}, dbs...))
	if err != nil {
		t.Fatal(err)
	}
	if streams.StdoutBuf.Len()+streams.StderrBuf.Len() != 0 {
		t.Fatal("clean databases produced findings")
	}
}

func TestCheckGpToolkitDependenciesReportsBlockersAndContinues(t *testing.T) {
	list, mock := toolkitMock(t)
	mock.ExpectQuery(toolkitDatabasesQuery).WillReturnRows(sqlmock.NewRows([]string{"datname"}).AddRow("second").AddRow("first"))
	mock.ExpectClose()
	first, mock := toolkitMock(t)
	mock.ExpectQuery(gpToolkitDependenciesSQL).WillReturnRows(sqlmock.NewRows([]string{"dependent", "referenced"}).
		AddRow("rule _RETURN on view public.wrapper", "view gp_toolkit.gp_locks").
		AddRow("column diagnostic of table public.saved", "type gp_toolkit.gp_param_setting_t")).RowsWillBeClosed()
	toolkitEmptyWarnings(mock)
	mock.ExpectClose()
	second, mock := toolkitMock(t)
	toolkitEmptyDependencies(mock)
	toolkitEmptyWarnings(mock)
	mock.ExpectClose()
	streams := &step.BufferedStreams{}
	err := checkGpToolkitDependencies(streams,
		toolkitOpener(t, []string{"template1", "first", "second"}, list, first, second))
	var action utils.NextActionErr
	if !errors.As(err, &action) {
		t.Fatalf("got %v, want NextActionErr", err)
	}
	if !strings.Contains(action.NextAction, "Save the definitions and any data") ||
		!strings.Contains(action.NextAction, "target gp_toolkit extension has been installed") {
		t.Errorf("missing remediation guidance: %s", action.NextAction)
	}
	for _, detail := range []string{
		`Database "first": rule _RETURN on view public.wrapper depends on view gp_toolkit.gp_locks`,
		`Database "first": column diagnostic of table public.saved depends on type gp_toolkit.gp_param_setting_t`,
	} {
		if !strings.Contains(streams.StdoutBuf.String(), detail) {
			t.Errorf("missing finding %q in %q", detail, streams.StdoutBuf.String())
		}
	}
}

func TestCheckGpToolkitDependenciesWarnsWithoutBlocking(t *testing.T) {
	list, mock := toolkitMock(t)
	mock.ExpectQuery(toolkitDatabasesQuery).WillReturnRows(sqlmock.NewRows([]string{"datname"}).AddRow("template1"))
	mock.ExpectClose()
	db, mock := toolkitMock(t)
	toolkitEmptyDependencies(mock)
	mock.ExpectQuery(gpToolkitPossibleReferencesSQL).WillReturnRows(sqlmock.NewRows([]string{"function"}).
		AddRow("function public.wrapper()").AddRow("function public.saved_path()")).RowsWillBeClosed()
	mock.ExpectClose()
	streams := &step.BufferedStreams{}
	if err := checkGpToolkitDependencies(streams,
		toolkitOpener(t, []string{"template1", "template1"}, list, db)); err != nil {
		t.Fatalf("warnings blocked upgrade: %v", err)
	}
	if streams.StdoutBuf.Len() != 0 {
		t.Fatal("warnings reported as definite dependencies")
	}
	for _, detail := range []string{`WARNING: database "template1"`, "public.wrapper()", "public.saved_path()", "possible reference", "false positives"} {
		if !strings.Contains(streams.StderrBuf.String(), detail) {
			t.Errorf("missing warning detail %q", detail)
		}
	}
}

func TestCheckGpToolkitDependenciesContinuesAfterDatabaseError(t *testing.T) {
	want := errors.New("catalog unavailable")
	list, mock := toolkitMock(t)
	mock.ExpectQuery(toolkitDatabasesQuery).WillReturnRows(sqlmock.NewRows([]string{"datname"}).AddRow("a").AddRow("b"))
	mock.ExpectClose()
	a, mock := toolkitMock(t)
	mock.ExpectQuery(gpToolkitDependenciesSQL).WillReturnError(want)
	mock.ExpectClose()
	b, mock := toolkitMock(t)
	mock.ExpectQuery(gpToolkitDependenciesSQL).WillReturnRows(sqlmock.NewRows([]string{"dependent", "referenced"}).
		AddRow("view public.wrapper", "view gp_toolkit.gp_locks"))
	toolkitEmptyWarnings(mock)
	mock.ExpectClose()
	err := checkGpToolkitDependencies(step.DevNullStream,
		toolkitOpener(t, []string{"template1", "a", "b"}, list, a, b))
	var errs errorlist.Errors
	if !errors.As(err, &errs) || len(errs) != 2 {
		t.Fatalf("got %v, want both query error and dependency blocker", err)
	}
	if !errors.Is(errs[0], want) || !strings.Contains(errs[0].Error(), `database "a"`) {
		t.Errorf("query error lost database context: %v", errs[0])
	}
	var action utils.NextActionErr
	if !errors.As(errs[1], &action) {
		t.Errorf("missing blocker after failed database query: %v", errs[1])
	}
}

func TestCheckGpToolkitDependenciesDatabaseListErrors(t *testing.T) {
	want := errors.New("database listing failed")
	for _, mode := range []string{"query", "scan", "rows", "close"} {
		t.Run(mode, func(t *testing.T) {
			db, mock := toolkitMock(t)
			query := mock.ExpectQuery(toolkitDatabasesQuery)
			switch mode {
			case "query":
				query.WillReturnError(want)
			case "scan":
				query.WillReturnRows(sqlmock.NewRows([]string{"wrong", "shape"}).AddRow("a", "b"))
			case "rows":
				query.WillReturnRows(sqlmock.NewRows([]string{"datname"}).AddRow("a").RowError(0, want))
			case "close":
				query.WillReturnRows(sqlmock.NewRows([]string{"datname"}).AddRow("a"))
			}
			close := mock.ExpectClose()
			if mode == "close" {
				close.WillReturnError(want)
			}
			err := checkGpToolkitDependencies(step.DevNullStream, toolkitOpener(t, []string{"template1"}, db))
			if err == nil || !strings.Contains(err.Error(), "listing databases for gp_toolkit dependency check") {
				t.Fatalf("missing listing error context: %v", err)
			}
			if mode != "scan" && !errors.Is(err, want) {
				t.Errorf("got %v, want wrapped %v", err, want)
			}
		})
	}
}

type toolkitErrorWriter struct{ err error }

func (w toolkitErrorWriter) Write([]byte) (int, error) { return 0, w.err }

type toolkitTestStreams struct{ stdout, stderr io.Writer }

func (s toolkitTestStreams) Stdout() io.Writer { return s.stdout }
func (s toolkitTestStreams) Stderr() io.Writer { return s.stderr }

func TestCheckGpToolkitDatabaseErrors(t *testing.T) {
	want := errors.New("test failure")
	for _, phase := range []string{"dependencies", "warnings"} {
		for _, mode := range []string{"query", "scan", "rows", "rows close", "write"} {
			t.Run(phase+"/"+mode, func(t *testing.T) {
				db, mock := toolkitMock(t)
				querySQL := gpToolkitDependenciesSQL
				rows := sqlmock.NewRows([]string{"dependent", "referenced"}).AddRow("view public.wrapper", "view gp_toolkit.gp_locks")
				streams := toolkitTestStreams{io.Discard, io.Discard}
				if phase == "warnings" {
					toolkitEmptyDependencies(mock)
					querySQL = gpToolkitPossibleReferencesSQL
					rows = sqlmock.NewRows([]string{"function"}).AddRow("function public.wrapper()")
				}
				query := mock.ExpectQuery(querySQL)
				switch mode {
				case "query":
					query.WillReturnError(want)
				case "scan":
					query.WillReturnRows(sqlmock.NewRows([]string{}).AddRow()).RowsWillBeClosed()
				case "rows":
					query.WillReturnRows(rows.RowError(0, want)).RowsWillBeClosed()
				case "rows close":
					query.WillReturnRows(rows.CloseError(want)).RowsWillBeClosed()
				case "write":
					query.WillReturnRows(rows).RowsWillBeClosed()
					if phase == "dependencies" {
						streams.stdout = toolkitErrorWriter{want}
					} else {
						streams.stderr = toolkitErrorWriter{want}
					}
				}
				mock.ExpectClose()
				found, err := checkGpToolkitDatabase(streams, db, "regression")
				if err == nil {
					t.Fatal("expected check error")
				}
				if mode != "scan" && !errors.Is(err, want) {
					t.Errorf("got %v, want wrapped %v", err, want)
				}
				wantFound := phase == "dependencies" && (mode == "rows close" || mode == "write")
				if found != wantFound {
					t.Errorf("found %v, want %v", found, wantFound)
				}
			})
		}
	}

	t.Run("database close", func(t *testing.T) {
		db, mock := toolkitMock(t)
		toolkitEmptyDependencies(mock)
		toolkitEmptyWarnings(mock)
		mock.ExpectClose().WillReturnError(want)
		found, err := checkGpToolkitDatabase(step.DevNullStream, db, "regression")
		if found || !errors.Is(err, want) {
			t.Errorf("got found=%v err=%v, want no finding and close error", found, err)
		}
	})
}
