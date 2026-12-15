// Copyright (c) 2026
// SPDX-License-Identifier: Apache-2.0

package hub

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/blang/semver/v4"
	"github.com/jackc/pgx/v4"
	"github.com/jackc/pgx/v4/stdlib"

	"github.com/greenplum-db/gpupgrade/greenplum"
	"github.com/greenplum-db/gpupgrade/step"
)

// Run only against a disposable GP6 database. Every fixture is rolled back;
// the connection must have permission to create objects in gp_toolkit.
func TestGpToolkitDependenciesGP6(t *testing.T) {
	connstr := os.Getenv("GPUPGRADE_TEST_GP6_CONNSTR")
	if connstr == "" {
		t.Skip("set GPUPGRADE_TEST_GP6_CONNSTR to a disposable GP6 database")
	}
	db, err := sql.Open("pgx", connstr)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var version string
	if err := db.QueryRow("SELECT version()").Scan(&version); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(version, "Greenplum Database 6.") {
		t.Fatalf("expected GP6, got %s", version)
	}

	query := func(t *testing.T, tx *sql.Tx) ([][2]string, []string) {
		t.Helper()
		rows, err := tx.Query(gpToolkitDependenciesSQL)
		if err != nil {
			t.Fatal(err)
		}
		var dependencies [][2]string
		for rows.Next() {
			var pair [2]string
			if err := rows.Scan(&pair[0], &pair[1]); err != nil {
				t.Fatal(err)
			}
			dependencies = append(dependencies, pair)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		rows.Close()
		rows, err = tx.Query(gpToolkitPossibleReferencesSQL)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var warnings []string
		for rows.Next() {
			var warning string
			if err := rows.Scan(&warning); err != nil {
				t.Fatal(err)
			}
			warnings = append(warnings, warning)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return dependencies, warnings
	}

	cases := []struct {
		name       string
		setup      string
		dependents []string
		warnings   []string
		forbidden  []string
	}{
		{name: "stock toolkit has no external references"},
		{
			name: "view dependencies are direct and include quoted identifiers",
			setup: `CREATE VIEW toolkit_check."direct view" AS SELECT * FROM gp_toolkit.__gp_user_namespaces;
CREATE VIEW toolkit_check.chained_view AS SELECT * FROM toolkit_check."direct view";`,
			dependents: []string{`toolkit_check."direct view"`},
			forbidden:  []string{"chained_view"},
		},
		{
			name: "row and array types used by functions tables and domains",
			setup: `CREATE TYPE gp_toolkit.__gpupgrade_check_type AS (a integer);
CREATE FUNCTION toolkit_check.row_function() RETURNS gp_toolkit.__gpupgrade_check_type LANGUAGE sql AS 'SELECT 1';
CREATE FUNCTION toolkit_check.array_function() RETURNS gp_toolkit.__gpupgrade_check_type[] LANGUAGE plpgsql AS 'BEGIN RETURN NULL; END';
CREATE TABLE toolkit_check.typed_table(a gp_toolkit.__gpupgrade_check_type, b gp_toolkit.__gpupgrade_check_type[]) DISTRIBUTED RANDOMLY;
CREATE DOMAIN toolkit_check.typed_domain AS gp_toolkit.__gpupgrade_check_type[];`,
			dependents: []string{"row_function", "array_function", "typed_table", "typed_domain"},
		},
		{
			name: "default and operator expression dependencies",
			setup: `CREATE FUNCTION gp_toolkit.__gpupgrade_check_one(integer) RETURNS integer LANGUAGE sql IMMUTABLE AS 'SELECT $1';
CREATE FUNCTION gp_toolkit.__gpupgrade_check_sum(integer, integer) RETURNS integer LANGUAGE sql IMMUTABLE AS 'SELECT $1 + $2';
CREATE OPERATOR gp_toolkit.## (LEFTARG=integer, RIGHTARG=integer, PROCEDURE=gp_toolkit.__gpupgrade_check_sum);
CREATE TABLE toolkit_check.expression_table(a integer DEFAULT gp_toolkit.__gpupgrade_check_one(1), b integer,
 CONSTRAINT expression_check CHECK ((a OPERATOR(gp_toolkit.##) b) > 0)) DISTRIBUTED RANDOMLY;`,
			dependents: []string{"default for table toolkit_check.expression_table", "constraint expression_check"},
		},
		{
			name: "toolkit implementation objects are excluded",
			setup: `CREATE TYPE gp_toolkit.__gpupgrade_check_type AS (a integer);
CREATE FUNCTION gp_toolkit.__gpupgrade_check_one(integer) RETURNS integer LANGUAGE sql IMMUTABLE AS 'SELECT $1';
CREATE VIEW gp_toolkit.__gpupgrade_check_view AS SELECT * FROM gp_toolkit.__gp_user_namespaces;
CREATE TABLE gp_toolkit.__gpupgrade_check_table(a gp_toolkit.__gpupgrade_check_type,
 b integer DEFAULT gp_toolkit.__gpupgrade_check_one(1) CHECK (gp_toolkit.__gpupgrade_check_one(b) > 0)) DISTRIBUTED RANDOMLY;
CREATE FUNCTION gp_toolkit.__gpupgrade_check_trigger() RETURNS trigger LANGUAGE plpgsql AS 'BEGIN RETURN NEW; END';
CREATE TRIGGER check_trigger BEFORE INSERT ON gp_toolkit.__gpupgrade_check_table FOR EACH ROW EXECUTE PROCEDURE gp_toolkit.__gpupgrade_check_trigger();
CREATE FUNCTION gp_toolkit.__gpupgrade_check_cmp(integer, integer) RETURNS integer LANGUAGE sql IMMUTABLE STRICT
 AS 'SELECT CASE WHEN $1 < $2 THEN -1 WHEN $1 > $2 THEN 1 ELSE 0 END';
CREATE OPERATOR CLASS gp_toolkit.__gpupgrade_check_ops FOR TYPE integer USING btree AS
 OPERATOR 1 < (integer, integer), OPERATOR 2 <= (integer, integer), OPERATOR 3 = (integer, integer),
 OPERATOR 4 >= (integer, integer), OPERATOR 5 > (integer, integer),
 FUNCTION 1 gp_toolkit.__gpupgrade_check_cmp(integer, integer);`,
		},
		{
			name: "external opclass implementation dependencies still block",
			setup: `CREATE FUNCTION gp_toolkit.__gpupgrade_check_cmp(integer, integer) RETURNS integer LANGUAGE sql IMMUTABLE STRICT
 AS 'SELECT CASE WHEN $1 < $2 THEN -1 WHEN $1 > $2 THEN 1 ELSE 0 END';
CREATE OPERATOR CLASS toolkit_check.external_ops FOR TYPE integer USING btree AS
 OPERATOR 1 < (integer, integer), OPERATOR 2 <= (integer, integer), OPERATOR 3 = (integer, integer),
 OPERATOR 4 >= (integer, integer), OPERATOR 5 > (integer, integer),
 FUNCTION 1 gp_toolkit.__gpupgrade_check_cmp(integer, integer);`,
			dependents: []string{"toolkit_check.external_ops"},
		},
		{
			name: "temporary relations and attached objects are excluded",
			setup: `CREATE TYPE gp_toolkit.__gpupgrade_check_type AS (a integer);
CREATE FUNCTION gp_toolkit.__gpupgrade_check_one(integer) RETURNS integer LANGUAGE sql IMMUTABLE AS 'SELECT $1';
CREATE TEMP VIEW temporary_view AS SELECT * FROM gp_toolkit.__gp_user_namespaces;
CREATE TEMP TABLE temporary_table(a gp_toolkit.__gpupgrade_check_type,
 b integer DEFAULT gp_toolkit.__gpupgrade_check_one(1) CHECK (gp_toolkit.__gpupgrade_check_one(b) > 0)) DISTRIBUTED RANDOMLY;`,
		},
		{
			name: "function bodies and saved search paths produce only warnings",
			setup: `CREATE FUNCTION toolkit_check.sql_wrapper() RETURNS bigint LANGUAGE sql AS 'SELECT count(*) FROM gp_toolkit.__gp_user_namespaces';
CREATE FUNCTION toolkit_check.plpgsql_wrapper() RETURNS bigint LANGUAGE plpgsql AS 'BEGIN RETURN (SELECT count(*) FROM gp_toolkit.__gp_user_namespaces); END';
CREATE FUNCTION toolkit_check.path_wrapper() RETURNS integer LANGUAGE sql SET search_path=gp_toolkit,pg_catalog AS 'SELECT 1';
CREATE FUNCTION toolkit_check.comment_match() RETURNS integer LANGUAGE sql AS 'SELECT 1 -- gp_toolkit needs a manual review';
CREATE FUNCTION toolkit_check.lookalike() RETURNS text LANGUAGE sql AS $$SELECT 'my_gp_toolkit_helper and gp_toolkitish'::text$$;`,
			warnings: []string{"sql_wrapper", "plpgsql_wrapper", "path_wrapper", "comment_match"},
		},
		{
			name: "body matching is independent of string literal mode",
			setup: `SET LOCAL standard_conforming_strings=off;
CREATE FUNCTION toolkit_check.string_mode_wrapper() RETURNS bigint LANGUAGE sql AS 'SELECT count(*) FROM gp_toolkit.__gp_user_namespaces';
CREATE FUNCTION toolkit_check.string_mode_path() RETURNS integer LANGUAGE sql SET search_path=gp_toolkit,pg_catalog AS 'SELECT 1';`,
			warnings: []string{"string_mode_wrapper", "string_mode_path"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tx, err := db.BeginTx(context.Background(), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if _, err := tx.Exec(`SET LOCAL search_path=pg_catalog; CREATE SCHEMA toolkit_check;` + tc.setup); err != nil {
				t.Fatal(err)
			}
			dependencies, warnings := query(t, tx)
			if len(tc.dependents) == 0 && len(dependencies) != 0 {
				t.Fatalf("unexpected blocking dependencies: %v", dependencies)
			}
			for _, wanted := range tc.dependents {
				found := false
				for _, pair := range dependencies {
					found = found || strings.Contains(pair[0], wanted)
					if !strings.Contains(pair[1], "gp_toolkit") {
						t.Errorf("unexpected referenced object %q", pair[1])
					}
				}
				if !found {
					t.Errorf("missing dependent %q in %v", wanted, dependencies)
				}
			}
			for _, forbidden := range tc.forbidden {
				for _, pair := range dependencies {
					if strings.Contains(pair[0], forbidden) {
						t.Errorf("reported indirect dependent %q", pair[0])
					}
				}
			}
			if len(warnings) != len(tc.warnings) {
				t.Fatalf("got warnings %v, want names %v", warnings, tc.warnings)
			}
			for _, wanted := range tc.warnings {
				found := false
				for _, warning := range warnings {
					found = found || strings.Contains(warning, wanted)
				}
				if !found {
					t.Errorf("missing warning %q in %v", wanted, warnings)
				}
			}
		})
	}
}

// Exercise the exported all-database check, including its connection handling.
// This needs a disposable local GP6 node and CREATE DATABASE privileges. The
// database created here is dropped even if an assertion fails.
func TestCheckGpToolkitDependenciesGP6(t *testing.T) {
	connstr := os.Getenv("GPUPGRADE_TEST_GP6_CONNSTR")
	if connstr == "" {
		t.Skip("set GPUPGRADE_TEST_GP6_CONNSTR to a disposable local GP6 node")
	}
	cfg, err := pgx.ParseConfig(connstr)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Host != "127.0.0.1" && cfg.Host != "localhost" {
		t.Skip("the public gpupgrade API connects to the local coordinator")
	}
	admin := stdlib.OpenDB(*cfg)
	defer admin.Close()
	var version, role string
	if err := admin.QueryRow("SELECT version(), current_setting('gp_role')").Scan(&version, &role); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(version, "Greenplum Database 6.") {
		t.Fatalf("expected GP6, got %s", version)
	}
	t.Setenv("PGUSER", cfg.User)
	t.Setenv("PGPASSWORD", cfg.Password)
	t.Setenv("PGSSLMODE", "disable")
	if role == "utility" {
		// pgx does not read PGOPTIONS. A private service supplies the utility
		// startup parameter without changing the production connection code.
		serviceFile := filepath.Join(t.TempDir(), "pg_service.conf")
		if err := os.WriteFile(serviceFile, []byte("[gpupgrade_utility_test]\ngp_session_role=utility\n"), 0600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("PGSERVICEFILE", serviceFile)
		t.Setenv("PGSERVICE", "gpupgrade_utility_test")
	}

	database := fmt.Sprintf("toolkit ?/#%%'\"\\ %d", time.Now().UnixNano())
	identifier := pgx.Identifier{database}.Sanitize()
	if _, err := admin.Exec("CREATE DATABASE " + identifier + " TEMPLATE template0"); err != nil {
		t.Fatal(err)
	}
	var fixture *sql.DB
	defer func() {
		if fixture != nil {
			if err := fixture.Close(); err != nil {
				t.Errorf("closing fixture connection: %v", err)
			}
		}
		if _, err := admin.Exec("DROP DATABASE " + identifier); err != nil {
			t.Errorf("removing test database %q: %v", database, err)
		}
	}()
	fixtureConfig := cfg.Copy()
	fixtureConfig.Database = database
	fixture = stdlib.OpenDB(*fixtureConfig)
	var connectedDatabase string
	if err := fixture.QueryRow("SELECT current_database()").Scan(&connectedDatabase); err != nil || connectedDatabase != database {
		t.Fatalf("fixture connection: database=%q, error=%v", connectedDatabase, err)
	}
	source := &greenplum.Cluster{
		Version: semver.Version{Major: 6}, Product: greenplum.ProductGreenplum,
		Primaries: greenplum.ContentToSegConfig{-1: {ContentID: -1, Port: int(cfg.Port), Role: greenplum.PrimaryRole}},
	}
	target := &greenplum.Cluster{Product: greenplum.ProductCloudberry}
	databaseLabel := fmt.Sprintf("%q", database)

	if _, err := fixture.Exec(`CREATE VIEW public.api_dependency AS SELECT * FROM gp_toolkit.__gp_user_namespaces`); err != nil {
		t.Fatal(err)
	}
	streams := &step.BufferedStreams{}
	err = CheckGpToolkitDependencies(streams, source, target)
	if err == nil || !strings.Contains(err.Error(), "source objects depend on gp_toolkit") {
		t.Fatalf("expected a dependency blocker, got %v", err)
	}
	if output := streams.StdoutBuf.String(); !strings.Contains(output, databaseLabel) || !strings.Contains(output, "public.api_dependency") {
		t.Fatalf("missing exact database/object details in %q", output)
	}
	t.Logf("public API blocked dependency in database %s", databaseLabel)

	if _, err := fixture.Exec(`DROP VIEW public.api_dependency;
CREATE FUNCTION public.api_wrapper() RETURNS bigint LANGUAGE sql AS 'SELECT count(*) FROM gp_toolkit.__gp_user_namespaces'`); err != nil {
		t.Fatal(err)
	}
	streams = &step.BufferedStreams{}
	if err := CheckGpToolkitDependencies(streams, source, target); err != nil {
		t.Fatalf("a possible function-body reference should only warn: %v", err)
	}
	if output := streams.StderrBuf.String(); !strings.Contains(output, databaseLabel) || !strings.Contains(output, "public.api_wrapper()") {
		t.Fatalf("missing exact database/function warning in %q", output)
	}
	if streams.StdoutBuf.Len() != 0 {
		t.Fatalf("unexpected blocking dependency output: %s", streams.StdoutBuf.String())
	}
	t.Log("public API returned only a warning for the SQL wrapper")

	if _, err := fixture.Exec(`DROP FUNCTION public.api_wrapper()`); err != nil {
		t.Fatal(err)
	}
	streams = &step.BufferedStreams{}
	if err := CheckGpToolkitDependencies(streams, source, target); err != nil {
		t.Fatalf("clean databases should pass: %v", err)
	}
	if streams.StdoutBuf.Len() != 0 || streams.StderrBuf.Len() != 0 {
		t.Fatalf("clean check produced output: stdout=%q stderr=%q", streams.StdoutBuf.String(), streams.StderrBuf.String())
	}
	t.Log("public API passed all connectable databases after fixture removal")
}
