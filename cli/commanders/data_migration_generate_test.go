// Copyright (c) 2017-2023 VMware, Inc. or its affiliates
// SPDX-License-Identifier: Apache-2.0

package commanders_test

import (
	"bufio"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/vbauerster/mpb/v8"

	"github.com/greenplum-db/gpupgrade/cli/commanders"
	"github.com/greenplum-db/gpupgrade/greenplum"
	"github.com/greenplum-db/gpupgrade/idl"
	"github.com/greenplum-db/gpupgrade/step"
	"github.com/greenplum-db/gpupgrade/testutils"
	"github.com/greenplum-db/gpupgrade/testutils/exectest"
	"github.com/greenplum-db/gpupgrade/utils"
	"github.com/greenplum-db/gpupgrade/utils/errorlist"
)

func PostgresGPVersion_6_7_1() {
	fmt.Println("postgres (Greenplum Database) 6.7.1 build commit:a21de286045072d8d1df64fa48752b7dfac8c1b7")
}

func ScriptWithWarning() {
	fmt.Fprintln(os.Stderr, "WARNING: client diagnostic")
	fmt.Println("SELECT 1;")
}

func init() {
	exectest.RegisterMains(
		PostgresGPVersion_6_7_1,
		ScriptWithWarning,
	)
}

func TestGenerateDataMigrationScripts(t *testing.T) {
	greenplum.SetVersionCommand(exectest.NewCommand(PostgresGPVersion_6_7_1))
	defer greenplum.ResetVersionCommand()

	t.Run("errors when failing to create output directory", func(t *testing.T) {
		expected := os.ErrPermission
		utils.System.MkdirAll = func(path string, perm os.FileMode) error {
			return expected
		}
		defer utils.ResetSystemFunctions()

		err := commanders.GenerateDataMigrationScripts(step.DevNullStream, false, "", 0, "", "", fstest.MapFS{})
		if !errors.Is(err, os.ErrPermission) {
			t.Errorf("got error %#v want %#v", err, os.ErrPermission)
		}
	})

	t.Run("returns without error when archiving scripts is skipped", func(t *testing.T) {
		utils.System.MkdirAll = func(path string, perm os.FileMode) error {
			return nil
		}
		defer utils.ResetSystemFunctions()

		resetStdin := testutils.SetStdin(t, "c\n")
		defer resetStdin()

		outputDirFS := fstest.MapFS{"current": {Mode: os.ModeDir}}

		err := commanders.GenerateDataMigrationScripts(step.DevNullStream, false, "", 0, "", "", outputDirFS)
		if err != nil {
			t.Errorf("unexpected error: %#v", err)
		}
	})

	t.Run("errors when archiving scripts fails", func(t *testing.T) {
		utils.System.MkdirAll = func(path string, perm os.FileMode) error {
			return nil
		}
		defer utils.ResetSystemFunctions()

		expected := os.ErrPermission
		utils.System.ReadDirFS = func(fsys fs.FS, name string) ([]fs.DirEntry, error) {
			return nil, expected
		}
		defer utils.ResetSystemFunctions()

		err := commanders.GenerateDataMigrationScripts(step.DevNullStream, false, "", 0, "", "", fstest.MapFS{})
		if !errors.Is(err, expected) {
			t.Errorf("got %v want %v", err, expected)
		}
	})

	t.Run("errors when getting databases fails", func(t *testing.T) {
		utils.System.MkdirAll = func(path string, perm os.FileMode) error {
			return nil
		}
		defer utils.ResetSystemFunctions()

		err := commanders.GenerateDataMigrationScripts(step.DevNullStream, false, "", 0, "", "", fstest.MapFS{})
		expected := "invalid port"
		if !strings.Contains(err.Error(), expected) {
			t.Errorf("got %+v, want %+v", err, expected)
		}
	})
}

func TestArchiveDataMigrationScriptsPrompt(t *testing.T) {
	fsys := fstest.MapFS{
		"current": {Mode: os.ModeDir},
	}

	t.Run("errors when failing to read current directory", func(t *testing.T) {
		expected := os.ErrPermission
		utils.System.ReadDirFS = func(fsys fs.FS, name string) ([]fs.DirEntry, error) {
			return nil, expected
		}
		defer utils.ResetSystemFunctions()

		err := commanders.ArchiveDataMigrationScriptsPrompt(step.DevNullStream, false, nil, fsys, "")
		if !errors.Is(err, expected) {
			t.Errorf("got %v want %v", err, expected)
		}
	})

	t.Run("returns if scripts are 'not' already generated and there is nothing to archive", func(t *testing.T) {
		err := commanders.ArchiveDataMigrationScriptsPrompt(step.DevNullStream, false, nil, fstest.MapFS{}, "")
		if err != nil {
			t.Errorf("unexpected error: %#v", err)
		}
	})

	t.Run("errors when failing to read input", func(t *testing.T) {
		reader := bufio.NewReader(strings.NewReader(""))
		err := commanders.ArchiveDataMigrationScriptsPrompt(step.DevNullStream, false, reader, fsys, "")
		expected := io.EOF
		if !errors.Is(err, expected) {
			t.Errorf("got error %#v, want %#v", err, expected)
		}
	})

	t.Run("archives previously generated scripts when user selects [a]rchive", func(t *testing.T) {
		outputDir := testutils.GetTempDir(t, "")
		defer testutils.MustRemoveAll(t, outputDir)

		testutils.MustCreateDir(t, filepath.Join(outputDir, "current"))

		reader := bufio.NewReader(strings.NewReader("a\n"))
		err := commanders.ArchiveDataMigrationScriptsPrompt(step.DevNullStream, false, reader, fsys, outputDir)
		if err != nil {
			t.Errorf("unexpected error: %#v", err)
		}

		testutils.PathMustExist(t, filepath.Join(outputDir, "archive"))
		testutils.PathMustNotExist(t, filepath.Join(outputDir, "current"))
	})

	t.Run("errors when failing to make archive directory when user selects [a]rchive", func(t *testing.T) {
		expected := os.ErrPermission
		utils.System.MkdirAll = func(path string, perm os.FileMode) error {
			return expected
		}
		defer utils.ResetSystemFunctions()

		reader := bufio.NewReader(strings.NewReader("a\n"))
		err := commanders.ArchiveDataMigrationScriptsPrompt(step.DevNullStream, false, reader, fsys, "")
		if !errors.Is(err, os.ErrPermission) {
			t.Errorf("got error %#v want %#v", err, os.ErrPermission)
		}
	})

	t.Run("errors when failing to move current directory to archive directory when user selects [a]rchive", func(t *testing.T) {
		utils.System.MkdirAll = func(path string, perm os.FileMode) error {
			return nil // don't actually create the directory which causes the later move to fail
		}
		defer utils.ResetSystemFunctions()

		reader := bufio.NewReader(strings.NewReader("a\n"))
		err := commanders.ArchiveDataMigrationScriptsPrompt(step.DevNullStream, false, reader, fsys, "")
		var exitError *exec.ExitError
		if !errors.As(err, &exitError) {
			t.Errorf("got %T, want %T", err, exitError)
		}
	})

	t.Run("returns skip error when user selects 'c'ontinue", func(t *testing.T) {
		reader := bufio.NewReader(strings.NewReader("c\n"))
		err := commanders.ArchiveDataMigrationScriptsPrompt(step.DevNullStream, false, reader, fsys, "")
		expected := step.Skip
		if !errors.Is(err, expected) {
			t.Errorf("got error %#v, want %#v", err, expected)
		}
	})

	t.Run("returns canceled error when user selects 'q'uit", func(t *testing.T) {
		reader := bufio.NewReader(strings.NewReader("q\n"))
		err := commanders.ArchiveDataMigrationScriptsPrompt(step.DevNullStream, false, reader, fsys, "")
		expected := step.Quit
		if !errors.Is(err, expected) {
			t.Errorf("got error %#v, want %#v", err, expected)
		}
	})

	t.Run("re-prompts when user enters 'b'ad input", func(t *testing.T) {
		d := BufferStandardDescriptors(t)

		reader := bufio.NewReader(strings.NewReader("b\nq\n"))
		err := commanders.ArchiveDataMigrationScriptsPrompt(step.StdStreams, false, reader, fsys, "")
		if !errors.Is(err, step.Quit) {
			t.Errorf("got error %#v, want %#v", err, step.Quit)
		}

		stdout, stderr := d.Collect()
		d.Close()
		if len(stderr) != 0 {
			t.Errorf("unexpected stderr %#v", string(stderr))
		}

		actual := string(stdout)
		expected := "[a]rchive and re-generate scripts"
		matches := 0
		for _, part := range strings.Split(actual, "\n") {
			if strings.Contains(part, expected) {
				matches++
			}
		}

		if matches != 2 {
			t.Errorf("got %d matches, want 2", matches)
		}
	})
}

type singleWriteStream struct {
	written bool
}

func (s *singleWriteStream) Write(p []byte) (int, error) {
	if s.written {
		return 0, io.ErrClosedPipe
	}
	s.written = true
	return len(p), nil
}

func TestGenerateScriptsPerDatabase(t *testing.T) {
	greenplum.SetVersionCommand(exectest.NewCommand(PostgresGPVersion_6_7_1))
	defer greenplum.ResetVersionCommand()

	t.Run("generates scripts without installing procedural languages", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatalf("couldn't create sqlmock: %v", err)
		}
		defer testutils.FinishMock(mock, t)

		commanders.SetBootstrapConnectionFunction(func(destination idl.ClusterDestination, gphome string, port int) (*sql.DB, error) {
			return db, nil
		})
		defer commanders.ResetBootstrapConnectionFunction()

		outputDir := testutils.GetTempDir(t, "")
		defer testutils.MustRemoveAll(t, outputDir)

		testutils.MustCreateDir(t, filepath.Join(outputDir, "current"))

		expectPgDatabaseToReturn(mock).WillReturnRows(sqlmock.NewRows([]string{"datname", "quoted_datname"}).AddRow("postgres", "postgres"))

		numCalls := 0
		commanders.SetPsqlCommand(exectest.NewCommandWithVerifier(Success, func(utility string, args ...string) {
			numCalls++

			expectedUtility := "/usr/local/gpdb6/bin/psql"
			if utility != expectedUtility {
				t.Errorf("got %q want %q", utility, expectedUtility)
			}

			actualSql := args[9:10]
			var expected []string
			switch numCalls {
			case 1:
				expected = []string{"DROP SCHEMA IF EXISTS __gpupgrade_tmp_generator CASCADE; CREATE SCHEMA __gpupgrade_tmp_generator;"}
			case 2:
				expected = []string{"DROP TABLE IF EXISTS __gpupgrade_tmp_generator.__temp_views_list; DROP SCHEMA IF EXISTS __gpupgrade_tmp_generator CASCADE;"}
			default:
				t.Errorf("unexpected SQL command: %q", actualSql)
				return
			}
			if !reflect.DeepEqual(actualSql, expected) {
				t.Errorf("got sql %q, want %q", actualSql, expected)
			}
		}))
		defer commanders.ResetPsqlCommand()

		commanders.SetPsqlFileCommand(exectest.NewCommandWithVerifier(Success, func(utility string, args ...string) {
			if len(args) < 2 || args[0] != "-v" || args[1] != "ON_ERROR_STOP=1" {
				t.Errorf("SQL files must stop on errors, got arguments %q", args)
			}
		}))
		defer commanders.ResetPsqlFileCommand()

		utils.System.DirFS = func(dir string) fs.FS {
			return fstest.MapFS{
				idl.Step_initialize.String(): {Mode: os.ModeDir},
				filepath.Join(idl.Step_initialize.String(), "unique_primary_foreign_key_constraint"):                                                                {Mode: os.ModeDir},
				filepath.Join(idl.Step_initialize.String(), "unique_primary_foreign_key_constraint", "migration_postgres_gen_drop_constraint_2_primary_unique.sql"): {},
				idl.Step_execute.String(): {Mode: os.ModeDir},
				filepath.Join(idl.Step_execute.String(), "unique_primary_foreign_key_constraint"):                                                                {Mode: os.ModeDir},
				filepath.Join(idl.Step_execute.String(), "unique_primary_foreign_key_constraint", "migration_postgres_gen_drop_constraint_2_primary_unique.sql"): {},
				idl.Step_finalize.String(): {Mode: os.ModeDir},
				filepath.Join(idl.Step_finalize.String(), "unique_primary_foreign_key_constraint"):                                                                {Mode: os.ModeDir},
				filepath.Join(idl.Step_finalize.String(), "unique_primary_foreign_key_constraint", "migration_postgres_gen_drop_constraint_2_primary_unique.sql"): {},
				idl.Step_revert.String(): {Mode: os.ModeDir},
				filepath.Join(idl.Step_revert.String(), "unique_primary_foreign_key_constraint"):                                                                {Mode: os.ModeDir},
				filepath.Join(idl.Step_revert.String(), "unique_primary_foreign_key_constraint", "migration_postgres_gen_drop_constraint_2_primary_unique.sql"): {},
				idl.Step_stats.String(): {Mode: os.ModeDir},
				filepath.Join(idl.Step_stats.String(), "unique_primary_foreign_key_constraint"):                                                                {Mode: os.ModeDir},
				filepath.Join(idl.Step_stats.String(), "unique_primary_foreign_key_constraint", "migration_postgres_gen_drop_constraint_2_primary_unique.sql"): {},
			}
		}
		defer utils.ResetSystemFunctions()

		err = commanders.GenerateDataMigrationScripts(step.DevNullStream, true, "/usr/local/gpdb6", 0, "", outputDir, fstest.MapFS{})
		if err != nil {
			t.Errorf("unexpected error: %#v", err)
		}
		if numCalls != 2 {
			t.Errorf("got %d SQL commands, want only schema creation and cleanup", numCalls)
		}
	})

	t.Run("errors when creating the generator schema fails", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatalf("couldn't create sqlmock: %v", err)
		}
		defer testutils.FinishMock(mock, t)

		commanders.SetBootstrapConnectionFunction(func(destination idl.ClusterDestination, gphome string, port int) (*sql.DB, error) {
			return db, nil
		})
		defer commanders.ResetBootstrapConnectionFunction()

		expectPgDatabaseToReturn(mock).WillReturnRows(sqlmock.NewRows([]string{"datname", "quoted_datname"}).AddRow("postgres", "postgres"))

		utils.System.DirFS = func(dir string) fs.FS {
			return fstest.MapFS{}
		}
		defer utils.ResetSystemFunctions()

		utils.System.MkdirAll = func(path string, perm os.FileMode) error {
			return nil
		}
		defer utils.ResetSystemFunctions()

		commanders.SetPsqlCommand(exectest.NewCommand(FailedMain))
		defer commanders.ResetPsqlCommand()

		err = commanders.GenerateDataMigrationScripts(step.DevNullStream, false, "", 0, "", "", fstest.MapFS{})
		var exitError *exec.ExitError
		if !errors.As(err, &exitError) {
			t.Errorf("got %T, want %T", err, exitError)
		}
	})

	t.Run("errors when create_find_view_dep_function.sql fails", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatalf("couldn't create sqlmock: %v", err)
		}
		defer testutils.FinishMock(mock, t)

		commanders.SetBootstrapConnectionFunction(func(destination idl.ClusterDestination, gphome string, port int) (*sql.DB, error) {
			return db, nil
		})
		defer commanders.ResetBootstrapConnectionFunction()

		expectPgDatabaseToReturn(mock).WillReturnRows(sqlmock.NewRows([]string{"datname", "quoted_datname"}).AddRow("postgres", "postgres"))

		utils.System.DirFS = func(dir string) fs.FS {
			return fstest.MapFS{}
		}
		defer utils.ResetSystemFunctions()

		utils.System.MkdirAll = func(path string, perm os.FileMode) error {
			return nil
		}
		defer utils.ResetSystemFunctions()

		cleanedUp := false
		commanders.SetPsqlCommand(exectest.NewCommandWithVerifier(Success, func(_ string, args ...string) {
			cleanedUp = strings.HasSuffix(args[len(args)-1], "DROP SCHEMA IF EXISTS __gpupgrade_tmp_generator CASCADE;")
		}))
		defer commanders.ResetPsqlCommand()

		commanders.SetPsqlFileCommand(exectest.NewCommand(FailedMain))
		defer commanders.ResetPsqlFileCommand()

		err = commanders.GenerateDataMigrationScripts(step.DevNullStream, false, "", 0, "", "", fstest.MapFS{})
		var exitError *exec.ExitError
		if !errors.As(err, &exitError) {
			t.Errorf("got %T, want %T", err, exitError)
		}
		if !cleanedUp {
			t.Error("expected generator schema cleanup after setup failure")
		}
	})

	t.Run("waits for started phases and preserves errors when progress output fails", func(t *testing.T) {
		commanders.SetPsqlCommand(func(name string, args ...string) *exec.Cmd {
			if strings.Contains(args[len(args)-1], "CREATE SCHEMA") {
				return exectest.NewCommand(Success)(name, args...)
			}
			return exectest.NewCommand(FailedMain)(name, args...)
		})
		defer commanders.ResetPsqlCommand()
		commanders.SetPsqlFileCommand(exectest.NewCommand(Success))
		defer commanders.ResetPsqlFileCommand()

		// The first phase will fail on the empty seed directory. The second
		// cannot start because its progress message fails.
		streams := testutils.DevNullSpy{OutStream: &singleWriteStream{}}
		db := commanders.DatabaseInfo{Datname: "postgres"}
		err := commanders.GenerateScriptsPerDatabase(streams, db, "", 5432, t.TempDir(), t.TempDir(), nil)
		var errs errorlist.Errors
		if !errors.As(err, &errs) || len(errs) != 3 {
			t.Fatalf("want progress, phase and cleanup errors, got %v", err)
		}
		var exitError *exec.ExitError
		if !errors.Is(errs[0], io.ErrClosedPipe) || !errors.Is(errs[1], fs.ErrNotExist) || !errors.As(errs[2], &exitError) {
			t.Errorf("unexpected errors: %v", errs)
		}
	})

	t.Run("reports generation errors from every database", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatalf("couldn't create sqlmock: %v", err)
		}
		defer testutils.FinishMock(mock, t)

		commanders.SetBootstrapConnectionFunction(func(destination idl.ClusterDestination, gphome string, port int) (*sql.DB, error) {
			return db, nil
		})
		defer commanders.ResetBootstrapConnectionFunction()

		expectPgDatabaseToReturn(mock).WillReturnRows(sqlmock.NewRows([]string{"datname", "quoted_datname"}).
			AddRow("postgres", "postgres").AddRow("template1", "template1"))

		utils.System.DirFS = func(dir string) fs.FS {
			return fstest.MapFS{}
		}
		defer utils.ResetSystemFunctions()

		utils.System.MkdirAll = func(path string, perm os.FileMode) error {
			return nil
		}
		defer utils.ResetSystemFunctions()

		commanders.SetPsqlCommand(exectest.NewCommand(Success))
		defer commanders.ResetPsqlCommand()

		commanders.SetPsqlFileCommand(exectest.NewCommand(Success))
		defer commanders.ResetPsqlFileCommand()

		err = commanders.GenerateDataMigrationScripts(step.DevNullStream, false, "", 0, "", "", fstest.MapFS{})
		var errs errorlist.Errors
		if !errors.As(err, &errs) {
			t.Fatalf("got error %#v, want type %T", err, errs)
		}

		if want := 2 * len(commanders.MigrationScriptPhases); len(errs) != want {
			t.Errorf("got %d errors want %d", len(errs), want)
		}

		for _, err := range errs {
			var pathError *os.PathError
			if !errors.As(err, &pathError) {
				t.Errorf("got type %T want %T", err, pathError)
			}
		}
	})
}

func TestGenerateScriptsPerPhase(t *testing.T) {
	phase := idl.Step_initialize
	gphome := "/usr/local/gpdb5"
	port := 123
	database := commanders.DatabaseInfo{Datname: "postgres", QuotedDatname: "postgres"}
	seedDir := "/usr/local/bin/greenplum/gpupgrade/data-migration-scripts/5-to-6-seed-scripts"
	outputDir := "/home/gpupgrade/data-migration"

	fsys := fstest.MapFS{
		idl.Step_initialize.String():                                                                      {Mode: os.ModeDir},
		filepath.Join(idl.Step_initialize.String(), "gphdfs_user_roles"):                                  {Mode: os.ModeDir},
		filepath.Join(idl.Step_initialize.String(), "gphdfs_user_roles", "gen_alter_gphdfs_roles.header"): {Data: []byte("gphdfs roles header\n")},
		filepath.Join(idl.Step_initialize.String(), "gphdfs_user_roles", "gen_alter_gphdfs_roles.sql"):    {},
	}

	progressBar := mpb.New()
	bar := progressBar.AddBar(int64(100))

	t.Run("keeps client warnings out of generated SQL", func(t *testing.T) {
		var logs strings.Builder
		defer log.SetOutput(log.Writer())
		log.SetOutput(&logs)

		commanders.SetPsqlFileCommand(exectest.NewCommand(ScriptWithWarning))
		defer commanders.ResetPsqlFileCommand()
		commanders.SetBashCommand(exectest.NewCommand(ScriptWithWarning))
		defer commanders.ResetBashCommand()

		seeds := fstest.MapFS{
			"initialize/example/query.sql": {},
			"initialize/example/script.sh": {},
		}
		dir := t.TempDir()
		err := commanders.GenerateScriptsPerPhase(phase, database, gphome, port, seedDir, seeds, dir, bar)
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{"query", "script"} {
			data, err := os.ReadFile(filepath.Join(dir, "current", "initialize", "example", "migration_postgres_"+name+".sql"))
			if err != nil {
				t.Fatal(err)
			}
			if want := "\\c postgres\nSELECT 1;\n"; string(data) != want {
				t.Errorf("%s generated %q, want %q", name, data, want)
			}
		}
		if got := strings.Count(logs.String(), "WARNING: client diagnostic"); got != 2 {
			t.Errorf("logged %d warnings, want 2", got)
		}
	})

	t.Run("errors when failing to read seed directory", func(t *testing.T) {
		err := commanders.GenerateScriptsPerPhase(phase, database, gphome, port, seedDir, fstest.MapFS{}, outputDir, bar)
		var expected *os.PathError
		if !errors.As(err, &expected) {
			t.Errorf("got error %#v, want %#v", err, expected)
		}
	})

	t.Run("errors when no script directories are found in the seed directory", func(t *testing.T) {
		fsys := fstest.MapFS{
			phase.String(): {Mode: os.ModeDir},
		}

		err := commanders.GenerateScriptsPerPhase(phase, database, gphome, port, seedDir, fsys, outputDir, bar)
		expected := "No seed files found"
		if !strings.Contains(err.Error(), expected) {
			t.Errorf("got error %#v, want %#v", err, expected)
		}
	})

	t.Run("only generates one global script rather than multiple scripts per database", func(t *testing.T) {
		commanders.SetPsqlFileCommand(exectest.NewCommand(SuccessScript))
		defer commanders.ResetPsqlFileCommand()

		utils.System.MkdirAll = func(path string, perm os.FileMode) error {
			return nil
		}
		defer utils.ResetSystemFunctions()

		utils.System.ReadFile = func(filename string) ([]byte, error) {
			return nil, nil
		}
		defer utils.ResetSystemFunctions()

		writeGeneratedScriptCalled := false
		utils.System.WriteFile = func(filename string, data []byte, perm os.FileMode) error {
			writeGeneratedScriptCalled = true

			expected := filepath.Join(outputDir, "current", phase.String(), "gphdfs_user_roles", "migration_postgres_gen_alter_gphdfs_roles.sql")
			if filename != expected {
				t.Errorf("got filename %q, want %q", filename, expected)
			}

			return nil
		}
		defer utils.ResetSystemFunctions()

		err := commanders.GenerateScriptsPerPhase(phase, database, gphome, port, seedDir, fsys, outputDir, bar)
		if err != nil {
			t.Errorf("unexpected error: %#v", err)
		}

		if !writeGeneratedScriptCalled {
			t.Error("expected writeFile to be called for generated script")
		}
	})

	t.Run("errors when failing to execute SQL script", func(t *testing.T) {
		commanders.SetPsqlFileCommand(exectest.NewCommand(FailedMain))
		defer commanders.ResetPsqlFileCommand()

		err := commanders.GenerateScriptsPerPhase(phase, database, gphome, port, seedDir, fsys, outputDir, bar)
		var exitError *exec.ExitError
		if !errors.As(err, &exitError) {
			t.Errorf("got %T, want %T", err, exitError)
		}
	})

	t.Run("errors when failing to execute .sh bash script", func(t *testing.T) {
		commanders.SetBashCommand(exectest.NewCommand(FailedMain))
		defer commanders.ResetBashCommand()

		fsys := fstest.MapFS{
			phase.String(): {Mode: os.ModeDir},
			filepath.Join(phase.String(), "gphdfs_user_roles"):                        {Mode: os.ModeDir},
			filepath.Join(phase.String(), "gphdfs_user_roles", "some_bash_script.sh"): {},
		}

		err := commanders.GenerateScriptsPerPhase(phase, database, gphome, port, seedDir, fsys, outputDir, bar)
		var exitError *exec.ExitError
		if !errors.As(err, &exitError) {
			t.Errorf("got %T, want %T", err, exitError)
		}
	})

	t.Run("errors when failing to execute .bash bash script", func(t *testing.T) {
		commanders.SetBashCommand(exectest.NewCommand(FailedMain))
		defer commanders.ResetBashCommand()

		fsys := fstest.MapFS{
			phase.String(): {Mode: os.ModeDir},
			filepath.Join(phase.String(), "gphdfs_user_roles"):                          {Mode: os.ModeDir},
			filepath.Join(phase.String(), "gphdfs_user_roles", "some_bash_script.bash"): {},
		}

		err := commanders.GenerateScriptsPerPhase(phase, database, gphome, port, seedDir, fsys, outputDir, bar)
		var exitError *exec.ExitError
		if !errors.As(err, &exitError) {
			t.Errorf("got %T, want %T", err, exitError)
		}
	})

	t.Run("errors when failing to read script directory", func(t *testing.T) {
		expected := os.ErrPermission
		utils.System.ReadDirFS = func(fsys fs.FS, name string) ([]fs.DirEntry, error) {
			return nil, expected
		}
		defer utils.ResetSystemFunctions()

		err := commanders.GenerateScriptsPerPhase(phase, database, gphome, port, seedDir, fsys, outputDir, bar)
		if !errors.Is(err, expected) {
			t.Errorf("got %v want %v", err, expected)
		}
	})

	t.Run("executes sql scripts with correct arguments including --no-psqlrc for the correct database", func(t *testing.T) {
		commanders.SetPsqlFileCommand(exectest.NewCommandWithVerifier(SuccessScript, func(utility string, args ...string) {
			expectedUtility := "/usr/local/gpdb5/bin/psql"
			if utility != expectedUtility {
				t.Errorf("got %q want %q", utility, expectedUtility)
			}

			additionalArgs := args[:6]
			expected := []string{"-v", "ON_ERROR_STOP=1", "--no-align", "--tuples-only", "--no-psqlrc", "--quiet"}
			if !reflect.DeepEqual(additionalArgs, expected) {
				t.Errorf("got args %q want %q", additionalArgs, expected)
			}

			database := args[7:8]
			expectedDatabase := []string{"postgres"}
			if !reflect.DeepEqual(database, expectedDatabase) {
				t.Errorf("got database %q, want %q", database, expectedDatabase)
			}

			port := args[11:12]
			expectedPort := []string{"123"}
			if !reflect.DeepEqual(port, expectedPort) {
				t.Errorf("got port %q, want %q", port, expectedPort)
			}

			seedScript := args[13:14]
			expectedSeedScript := []string{filepath.Join(seedDir, phase.String(), "unique_primary_foreign_key_constraint", "migration_postgres_gen_drop_constraint_2_primary_unique.sql")}
			if !reflect.DeepEqual(seedScript, expectedSeedScript) {
				t.Errorf("got seed script %q, want %q", seedScript, expectedSeedScript)
			}

		}))
		defer commanders.ResetPsqlFileCommand()

		utils.System.MkdirAll = func(path string, perm os.FileMode) error {
			return nil
		}
		defer utils.ResetSystemFunctions()

		writeGeneratedScriptCalled := false
		utils.System.WriteFile = func(filename string, data []byte, perm os.FileMode) error {
			writeGeneratedScriptCalled = true

			expected := filepath.Join(outputDir, "current", phase.String(), "unique_primary_foreign_key_constraint", "migration_postgres_migration_postgres_gen_drop_constraint_2_primary_unique.sql")
			if filename != expected {
				t.Errorf("got filename %q, want %q", filename, expected)
			}

			expected = "\\c postgres\nsuccessfully executed data migration SQL script"
			actual := string(data)
			if actual != expected {
				t.Errorf("got generated file contents %q, want %q", actual, expected)
			}

			return nil
		}
		defer utils.ResetSystemFunctions()

		fsys := fstest.MapFS{
			phase.String(): {Mode: os.ModeDir},
			filepath.Join(phase.String(), "unique_primary_foreign_key_constraint"):                                                                {Mode: os.ModeDir},
			filepath.Join(phase.String(), "unique_primary_foreign_key_constraint", "migration_postgres_gen_drop_constraint_2_primary_unique.sql"): {},
		}

		err := commanders.GenerateScriptsPerPhase(phase, database, gphome, port, seedDir, fsys, outputDir, bar)
		if err != nil {
			t.Errorf("unexpected error: %#v", err)
		}

		if !writeGeneratedScriptCalled {
			t.Error("expected writeFile to be called for generated script")
		}
	})

	t.Run("executes bash scripts for the correct database", func(t *testing.T) {
		commanders.SetBashCommand(exectest.NewCommandWithVerifier(SuccessScript, func(utility string, args ...string) {
			expectedUtility := filepath.Join(seedDir, idl.Step_stats.String(), "cluster_and_database_stats", "generate_database_stats.sh")
			if utility != expectedUtility {
				t.Errorf("got %q want %q", utility, expectedUtility)
			}

			actualArgs := args[0:]
			expected := []string{gphome, strconv.Itoa(port), database.Datname}
			if !reflect.DeepEqual(actualArgs, expected) {
				t.Errorf("got args %q want %q", actualArgs, expected)
			}
		}))
		defer commanders.ResetPsqlCommand()

		utils.System.MkdirAll = func(path string, perm os.FileMode) error {
			return nil
		}
		defer utils.ResetSystemFunctions()

		writeGeneratedScriptCalled := false
		utils.System.WriteFile = func(filename string, data []byte, perm os.FileMode) error {
			writeGeneratedScriptCalled = true

			expected := filepath.Join(outputDir, "current", idl.Step_stats.String(), "cluster_and_database_stats", "migration_postgres_generate_database_stats.sql")
			if filename != expected {
				t.Errorf("got filename %q, want %q", filename, expected)
			}

			expected = "\\c postgres\nsuccessfully executed data migration SQL script"
			actual := string(data)
			if actual != expected {
				t.Errorf("got generated file contents %q, want %q", actual, expected)
			}

			return nil
		}
		defer utils.ResetSystemFunctions()

		fsys := fstest.MapFS{
			idl.Step_stats.String(): {Mode: os.ModeDir},
			filepath.Join(idl.Step_stats.String(), "cluster_and_database_stats"):                               {Mode: os.ModeDir},
			filepath.Join(idl.Step_stats.String(), "cluster_and_database_stats", "generate_database_stats.sh"): {},
		}

		err := commanders.GenerateScriptsPerPhase(idl.Step_stats, database, gphome, port, seedDir, fsys, outputDir, bar)
		if err != nil {
			t.Errorf("unexpected error: %#v", err)
		}

		if !writeGeneratedScriptCalled {
			t.Error("expected writeFile to be called for generated script")
		}
	})

	t.Run("correctly adds the header file", func(t *testing.T) {
		commanders.SetPsqlFileCommand(exectest.NewCommand(SuccessScript))
		defer commanders.ResetPsqlFileCommand()

		utils.System.MkdirAll = func(path string, perm os.FileMode) error {
			return nil
		}
		defer utils.ResetSystemFunctions()

		writeGeneratedScriptCalled := false
		utils.System.WriteFile = func(filename string, data []byte, perm os.FileMode) error {
			writeGeneratedScriptCalled = true

			expected := filepath.Join(outputDir, "current", phase.String(), "gphdfs_user_roles", "migration_postgres_gen_alter_gphdfs_roles.sql")
			if filename != expected {
				t.Errorf("got filename %q, want %q", filename, expected)
			}

			expected = "\\c postgres\ngphdfs roles header\nsuccessfully executed data migration SQL script"
			actual := string(data)
			if actual != expected {
				t.Errorf("got generated file contents %q, want %q", actual, expected)
			}

			return nil
		}
		defer utils.ResetSystemFunctions()

		err := commanders.GenerateScriptsPerPhase(phase, database, gphome, port, seedDir, fsys, outputDir, bar)
		if err != nil {
			t.Errorf("unexpected error: %#v", err)
		}

		if !writeGeneratedScriptCalled {
			t.Error("expected writeFile to be called for generated script")
		}
	})

	t.Run("errors when failing to read header", func(t *testing.T) {
		commanders.SetPsqlFileCommand(exectest.NewCommand(SuccessScript))
		defer commanders.ResetPsqlFileCommand()

		expected := os.ErrPermission
		utils.System.ReadFileFS = func(f fs.FS, s string) ([]byte, error) {
			return nil, expected
		}
		defer utils.ResetSystemFunctions()

		err := commanders.GenerateScriptsPerPhase(phase, database, gphome, port, seedDir, fsys, outputDir, bar)
		if !errors.Is(err, os.ErrPermission) {
			t.Errorf("got error %#v want %#v", err, os.ErrPermission)
		}
	})

	t.Run("errors when failing to make script directory", func(t *testing.T) {
		commanders.SetPsqlFileCommand(exectest.NewCommand(SuccessScript))
		defer commanders.ResetPsqlFileCommand()

		expected := os.ErrPermission
		utils.System.MkdirAll = func(path string, perm os.FileMode) error {
			return expected
		}
		defer utils.ResetSystemFunctions()

		utils.System.WriteFile = func(filename string, data []byte, perm os.FileMode) error {
			return nil
		}
		defer utils.ResetSystemFunctions()

		err := commanders.GenerateScriptsPerPhase(phase, database, gphome, port, seedDir, fsys, outputDir, bar)
		if !errors.Is(err, os.ErrPermission) {
			t.Errorf("got error %#v want %#v", err, os.ErrPermission)
		}
	})

	t.Run("errors when failing to write generated sql script", func(t *testing.T) {
		commanders.SetPsqlFileCommand(exectest.NewCommand(SuccessScript))
		defer commanders.ResetPsqlFileCommand()

		utils.System.MkdirAll = func(path string, perm os.FileMode) error {
			return nil
		}
		defer utils.ResetSystemFunctions()

		expected := os.ErrPermission
		utils.System.WriteFile = func(filename string, data []byte, perm os.FileMode) error {
			return expected
		}
		defer utils.ResetSystemFunctions()

		err := commanders.GenerateScriptsPerPhase(phase, database, gphome, port, seedDir, fsys, outputDir, bar)
		if !errors.Is(err, os.ErrPermission) {
			t.Errorf("got error %#v want %#v", err, os.ErrPermission)
		}
	})
}

func TestRecreateGPHDFSExternalTables(t *testing.T) {
	for _, version := range []string{"5-to-6", "6-to-7"} {
		script := filepath.Join("..", "..", "data-migration-scripts", version+"-seed-scripts", "revert", "gphdfs_external_tables", "recreate_gphdfs_external_tables.sh")
		for _, tc := range []struct {
			name, query, dump, stdout, stderr string
			status                            int
		}{
			{"no tables", "exit 0", "exit 99", "", "", 0},
			{"query failure", "echo partial; echo 'connection failed' >&2; exit 2", "exit 99", "", "connection failed\n", 2},
			{"dump failure", "echo t", "echo 'dump failed' >&2; exit 3", "", "dump failed\n", 3},
			{
				name:   "multiple tables",
				query:  `printf '%s\n' t 'public."two words"'`,
				dump:   `printf '<%s>' "$@"`,
				stdout: `<-h><localhost><-p><5432><--schema-only><-t><t><-t><public."two words"><postgres>`,
			},
		} {
			t.Run(version+"/"+tc.name, func(t *testing.T) {
				home := t.TempDir()
				bin := filepath.Join(home, "bin")
				testutils.MustCreateDir(t, bin)
				for name, body := range map[string]string{"psql": tc.query, "pg_dump": tc.dump} {
					stub := "#!/bin/bash\n" + `[[ " $* " == *" -h localhost "* ]] || exit 98` + "\n" + body + "\n"
					if err := os.WriteFile(filepath.Join(bin, name), []byte(stub), 0700); err != nil {
						t.Fatal(err)
					}
				}
				cmd := exec.Command(script, home, "5432", "postgres")
				var stderr strings.Builder
				cmd.Stderr = &stderr
				output, err := cmd.Output()
				if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != tc.status || string(output) != tc.stdout || stderr.String() != tc.stderr {
					t.Errorf("got %v, stdout %q, stderr %q; want exit %d, stdout %q, stderr %q", err, output, stderr.String(), tc.status, tc.stdout, tc.stderr)
				}
			})
		}
	}
}

func TestGetDatabases(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatalf("couldn't create sqlmock: %v", err)
	}
	defer testutils.FinishMock(mock, t)

	seedDirFS := fstest.MapFS{
		idl.Step_initialize.String():                                                                      {Mode: os.ModeDir},
		filepath.Join(idl.Step_initialize.String(), "gphdfs_user_roles"):                                  {Mode: os.ModeDir},
		filepath.Join(idl.Step_initialize.String(), "gphdfs_user_roles", "gen_alter_gphdfs_roles.header"): {Data: []byte("gphdfs roles header\n")},
		filepath.Join(idl.Step_initialize.String(), "gphdfs_user_roles", "gen_alter_gphdfs_roles.sql"):    {},
	}

	t.Run("succeeds", func(t *testing.T) {
		expectPgDatabaseToReturn(mock).WillReturnRows(sqlmock.NewRows([]string{"datname", "quoted_datname"}).
			AddRow("template1", "template1").
			AddRow("postgres", "postgres"))

		databases, err := commanders.GetDatabases(db, seedDirFS)
		if err != nil {
			t.Errorf("unexpected error: %#v", err)
		}

		expected := []commanders.DatabaseInfo{
			{QuotedDatname: "template1", Datname: "template1", NumSeedScripts: 1},
			{QuotedDatname: "postgres", Datname: "postgres", NumSeedScripts: 2}}
		if !reflect.DeepEqual(databases, expected) {
			t.Errorf("got %v, want %v", databases, expected)
		}
	})

	t.Run("errors when failing to query", func(t *testing.T) {
		expected := os.ErrPermission
		expectPgDatabaseToReturn(mock).WillReturnError(expected)

		databases, err := commanders.GetDatabases(db, seedDirFS)
		if !errors.Is(err, expected) {
			t.Errorf("got %v want %v", err, expected)
		}

		if databases != nil {
			t.Error("expected nil databases")
		}
	})

	t.Run("errors when failing to scan", func(t *testing.T) {
		expectPgDatabaseToReturn(mock).WillReturnRows(sqlmock.NewRows([]string{}).
			AddRow()) // return less fields than scan expects

		databases, err := commanders.GetDatabases(db, seedDirFS)
		if !strings.Contains(err.Error(), "Scan") {
			t.Errorf(`expected %v to contain "Scan"`, err)
		}

		if databases != nil {
			t.Error("expected nil databases")
		}
	})

	t.Run("errors when iterating the rows cals", func(t *testing.T) {
		expected := os.ErrPermission
		expectPgDatabaseToReturn(mock).WillReturnRows(sqlmock.NewRows([]string{"datname"}).
			AddRow("postgres").
			RowError(0, expected))

		databases, err := commanders.GetDatabases(db, seedDirFS)
		if !errors.Is(err, expected) {
			t.Errorf("got %v want %v", err, expected)
		}

		if databases != nil {
			t.Error("expected nil databases")
		}
	})
}

func expectPgDatabaseToReturn(mock sqlmock.Sqlmock) *sqlmock.ExpectedQuery {
	return mock.ExpectQuery(`SELECT datname, quote_ident\(datname\) AS quoted_datname FROM pg_database WHERE datname != 'template0';`)
}
