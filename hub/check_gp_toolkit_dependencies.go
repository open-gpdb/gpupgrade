// Copyright (c) 2026
// SPDX-License-Identifier: Apache-2.0

package hub

import (
	"database/sql"
	"fmt"
	"sort"

	"github.com/jackc/pgx/v4"
	"github.com/jackc/pgx/v4/stdlib"
	"golang.org/x/xerrors"

	"github.com/greenplum-db/gpupgrade/greenplum"
	"github.com/greenplum-db/gpupgrade/step"
	"github.com/greenplum-db/gpupgrade/utils"
	"github.com/greenplum-db/gpupgrade/utils/errorlist"
)

// Namespace dependencies do not cover row/array types or relation-owned
// objects such as a view's rewrite rule. Include those explicitly so toolkit's
// own implementation is not reported as an external dependency. Temporary
// objects are excluded too: they are not part of the schema dump.
const gpToolkitDependenciesSQL = `
WITH namespaces AS (
    SELECT oid, nspname FROM pg_catalog.pg_namespace
    WHERE nspname = 'gp_toolkit' OR nspname ~ '^pg_(toast_)?temp_[0-9]+$'
), schema_objects AS (
    SELECT n.oid AS namespace_oid, 'pg_catalog.pg_namespace'::pg_catalog.regclass AS classid, n.oid AS objid
    FROM namespaces n
    UNION
    SELECT n.oid, d.classid, d.objid
    FROM pg_catalog.pg_depend d JOIN namespaces n
      ON d.refclassid = 'pg_catalog.pg_namespace'::pg_catalog.regclass AND d.refobjid = n.oid
    UNION
    SELECT c.relnamespace, 'pg_catalog.pg_class'::pg_catalog.regclass, c.oid
    FROM pg_catalog.pg_class c JOIN namespaces n ON n.oid = c.relnamespace
    UNION
    SELECT t.typnamespace, 'pg_catalog.pg_type'::pg_catalog.regclass, t.oid
    FROM pg_catalog.pg_type t JOIN namespaces n ON n.oid = t.typnamespace
    UNION
    SELECT c.connamespace, 'pg_catalog.pg_constraint'::pg_catalog.regclass, c.oid
    FROM pg_catalog.pg_constraint c JOIN namespaces n ON n.oid = c.connamespace
    UNION
    SELECT c.relnamespace, attached.classid, attached.objid
    FROM (
        SELECT 'pg_catalog.pg_rewrite'::pg_catalog.regclass AS classid, oid AS objid, ev_class AS relid
        FROM pg_catalog.pg_rewrite
        UNION ALL
        SELECT 'pg_catalog.pg_attrdef'::pg_catalog.regclass, oid, adrelid FROM pg_catalog.pg_attrdef
        UNION ALL
        SELECT 'pg_catalog.pg_trigger'::pg_catalog.regclass, oid, tgrelid FROM pg_catalog.pg_trigger
    ) attached
    JOIN pg_catalog.pg_class c ON c.oid = attached.relid
    JOIN namespaces n ON n.oid = c.relnamespace
)
SELECT DISTINCT pg_catalog.pg_describe_object(d.classid, d.objid, d.objsubid) AS dependent,
                pg_catalog.pg_describe_object(d.refclassid, d.refobjid, d.refobjsubid) AS referenced
FROM pg_catalog.pg_depend d
JOIN schema_objects toolkit ON toolkit.classid = d.refclassid AND toolkit.objid = d.refobjid
JOIN namespaces n ON n.oid = toolkit.namespace_oid AND n.nspname = 'gp_toolkit'
WHERE NOT EXISTS (
    SELECT 1 FROM schema_objects own WHERE own.classid = d.classid AND own.objid = d.objid
)
-- Exclude implementation objects owned by toolkit/temporary objects, including
-- their normal references (e.g. an opclass member's reference to a function).
AND NOT EXISTS (
    SELECT 1 FROM pg_catalog.pg_depend ownership
    JOIN schema_objects owner ON owner.classid = ownership.refclassid AND owner.objid = ownership.refobjid
    WHERE ownership.classid = d.classid AND ownership.objid = d.objid
      AND ownership.objsubid = 0 AND ownership.deptype = 'i'
)
ORDER BY 1, 2;`

// GP6 does not record dependencies for string function bodies. These matches
// are warnings, not proof: comments/string literals can match, and dynamically
// constructed or unqualified references can escape this check.
const gpToolkitPossibleReferencesSQL = `
SELECT pg_catalog.pg_describe_object('pg_catalog.pg_proc'::pg_catalog.regclass, p.oid, 0)
FROM pg_catalog.pg_proc p
JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
JOIN pg_catalog.pg_language l ON l.oid = p.prolang
WHERE n.nspname NOT IN ('pg_catalog', 'information_schema', 'gp_toolkit')
  AND n.nspname !~ '^pg_(toast_)?temp_[0-9]+$'
  AND ((l.lanname NOT IN ('c', 'internal') AND p.prosrc ~* E'\\mgp_toolkit\\M')
       OR EXISTS (SELECT 1 FROM pg_catalog.unnest(p.proconfig) setting
                  WHERE setting LIKE 'search_path=%' AND setting ~* E'\\mgp_toolkit\\M'))
ORDER BY 1;`

// CheckGpToolkitDependencies prevents restoring objects before the Cloudberry
// gp_toolkit extension they require exists. It only reads the GP6 catalogs.
func CheckGpToolkitDependencies(streams step.OutStreams, source, target *greenplum.Cluster) error {
	if source.Version.Major != 6 || source.IsCloudberry() || !target.IsCloudberry() {
		return nil
	}

	conn, err := pgx.ParseConfig(source.Connection())
	if err != nil {
		return xerrors.Errorf("connecting to source for gp_toolkit dependency check: %w", err)
	}
	conn.RuntimeParams["default_transaction_read_only"] = "on"
	return checkGpToolkitDependencies(streams, func(database string) *sql.DB {
		cfg := conn.Copy()
		// Assign the database as data, not as part of a URI: names can contain
		// URI delimiters, quotes, and backslashes.
		cfg.Database = database
		return stdlib.OpenDB(*cfg)
	})
}

func checkGpToolkitDependencies(streams step.OutStreams, openDB func(string) *sql.DB) error {
	db := openDB("template1")
	databases, err := GetConnectableDatabases(db)
	err = errorlist.Append(err, db.Close())
	if err != nil {
		return xerrors.Errorf("listing databases for gp_toolkit dependency check: %w", err)
	}
	sort.Strings(databases)

	found := false
	for _, database := range databases {
		dependent, dbErr := checkGpToolkitDatabase(streams, openDB(database), database)
		found = found || dependent
		if dbErr != nil {
			err = errorlist.Append(err, xerrors.Errorf("checking gp_toolkit dependencies in database %q: %w", database, dbErr))
		}
	}
	if found {
		err = errorlist.Append(err, utils.NewNextActionErr(
			fmt.Errorf("source objects depend on gp_toolkit; see the gpupgrade hub log for database/object details"),
			`Rerun this command with --verbose to display the database/object details and possible-reference warnings.
Save the definitions and any data of the reported dependent objects, then remove their gp_toolkit dependencies before retrying.
Recreate those objects after the upgrade, when the target gp_toolkit extension has been installed.
Only direct catalog dependencies are listed; review their dependents before making changes. Do not drop objects with CASCADE without reviewing what it removes.`))
	}
	return err
}

func checkGpToolkitDatabase(streams step.OutStreams, db *sql.DB, database string) (found bool, err error) {
	defer func() { err = errorlist.Append(err, db.Close()) }()
	rows, err := db.Query(gpToolkitDependenciesSQL)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	for rows.Next() {
		var dependent, referenced string
		if err := rows.Scan(&dependent, &referenced); err != nil {
			return found, err
		}
		found = true
		if _, err := fmt.Fprintf(streams.Stdout(), "Database %q: %s depends on %s\n", database, dependent, referenced); err != nil {
			return found, err
		}
	}
	if err := rows.Err(); err != nil {
		return found, err
	}
	if err := rows.Close(); err != nil {
		return found, err
	}

	warnings, err := db.Query(gpToolkitPossibleReferencesSQL)
	if err != nil {
		return found, err
	}
	defer warnings.Close()
	for warnings.Next() {
		var function string
		if err := warnings.Scan(&function); err != nil {
			return found, err
		}
		if _, err := fmt.Fprintf(streams.Stderr(), "WARNING: database %q: %s mentions gp_toolkit in its body or search_path; review this possible reference (text matches can be false positives).\n", database, function); err != nil {
			return found, err
		}
	}
	return found, warnings.Err()
}
