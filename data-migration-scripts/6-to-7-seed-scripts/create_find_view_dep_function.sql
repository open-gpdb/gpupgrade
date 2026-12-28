-- Copyright (c) 2017-2023 VMware, Inc. or its affiliates
-- SPDX-License-Identifier: Apache-2.0

SET client_min_messages TO WARNING;

CREATE OR REPLACE FUNCTION __gpupgrade_tmp_generator.find_view_dependencies()
RETURNS VOID AS
$$
DECLARE
    changed INTEGER;
    remaining INTEGER;
    current_level INTEGER := 0;
    output_order INTEGER := 0;
    dependent_view RECORD;
BEGIN
    -- These tables are ordinary tables: the phase generators use separate
    -- psql sessions and need to read __temp_views_list after this session exits.
    DROP TABLE IF EXISTS __gpupgrade_tmp_generator.__temp_views_list;
    CREATE TABLE __gpupgrade_tmp_generator.__temp_views_list (
        full_view_name TEXT, view_owner TEXT, view_order INTEGER
    ) DISTRIBUTED RANDOMLY;

    CREATE TABLE __gpupgrade_tmp_generator.__view_dependencies (
        depender OID, dependee OID
    ) DISTRIBUTED BY (depender);
    -- Dependency sorting updates this table. AO tables cannot be updated at
    -- repeatable-read isolation, regardless of the database's storage default.
    CREATE TABLE __gpupgrade_tmp_generator.__affected_views (
        view_oid OID, dependency_level INTEGER
    ) WITH (appendonly=false) DISTRIBUTED BY (view_oid);

    -- Keep every edge, including dependencies between identically named views
    -- in different schemas. A view's own rewrite-rule dependency is not an edge.
    INSERT INTO __gpupgrade_tmp_generator.__view_dependencies
    SELECT DISTINCT v.oid, referenced.oid
    FROM pg_catalog.pg_rewrite r
    JOIN pg_catalog.pg_depend d ON d.objid = r.oid
    JOIN pg_catalog.pg_class v ON v.oid = r.ev_class
    JOIN pg_catalog.pg_class referenced ON referenced.oid = d.refobjid
    JOIN pg_catalog.pg_namespace nv ON nv.oid = v.relnamespace
    JOIN pg_catalog.pg_namespace nr ON nr.oid = referenced.relnamespace
    WHERE d.classid = 'pg_catalog.pg_rewrite'::regclass
      AND d.refclassid = 'pg_catalog.pg_class'::regclass
      AND d.deptype = 'n'
      AND v.relkind = 'v'
      AND referenced.relkind = 'v'
      AND v.oid <> referenced.oid
      AND nv.nspname NOT LIKE 'pg_temp_%'
      AND nv.nspname NOT LIKE 'pg_toast_temp_%'
      AND nv.nspname NOT IN ('pg_catalog', 'information_schema', 'gp_toolkit')
      AND nr.nspname NOT LIKE 'pg_temp_%'
      AND nr.nspname NOT LIKE 'pg_toast_temp_%'
      AND nr.nspname NOT IN ('pg_catalog', 'information_schema', 'gp_toolkit');

    INSERT INTO __gpupgrade_tmp_generator.__affected_views (view_oid)
    SELECT DISTINCT v.oid
    FROM pg_catalog.pg_depend d
    JOIN pg_catalog.pg_rewrite r ON r.oid = d.objid
    JOIN pg_catalog.pg_class v ON v.oid = r.ev_class
    JOIN pg_catalog.pg_namespace nv ON nv.oid = v.relnamespace
    JOIN pg_catalog.pg_attribute a
      ON a.attrelid = d.refobjid AND a.attnum = d.refobjsubid
    JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
    JOIN pg_catalog.pg_namespace nc ON nc.oid = c.relnamespace
    WHERE d.classid = 'pg_catalog.pg_rewrite'::regclass
      AND d.refclassid = 'pg_catalog.pg_class'::regclass
      AND d.deptype = 'n'
      AND v.relkind = 'v'
      AND c.relkind = 'r'
      AND a.atttypid = 'pg_catalog.tsquery'::regtype
      AND NOT a.attisdropped
      AND nv.nspname NOT LIKE 'pg_temp_%'
      AND nv.nspname NOT LIKE 'pg_toast_temp_%'
      AND nv.nspname NOT IN ('pg_catalog', 'information_schema')
      AND nc.nspname NOT LIKE 'pg_temp_%'
      AND nc.nspname NOT LIKE 'pg_toast_temp_%'
      AND nc.nspname NOT IN ('pg_catalog', 'information_schema');

    -- Discover the complete affected subgraph before sorting it. Discovering a
    -- view through one parent does not imply its other parents can be ignored.
    LOOP
        INSERT INTO __gpupgrade_tmp_generator.__affected_views (view_oid)
        SELECT DISTINCT edge.depender
        FROM __gpupgrade_tmp_generator.__view_dependencies edge
        JOIN __gpupgrade_tmp_generator.__affected_views parent
          ON parent.view_oid = edge.dependee
        LEFT JOIN __gpupgrade_tmp_generator.__affected_views known
          ON known.view_oid = edge.depender
        WHERE known.view_oid IS NULL;
        GET DIAGNOSTICS changed = ROW_COUNT;
        EXIT WHEN changed = 0;
    END LOOP;

    SELECT count(*) INTO remaining
    FROM __gpupgrade_tmp_generator.__affected_views;
    WHILE remaining > 0 LOOP
        current_level := current_level + 1;
        -- Only schedule a view once all its affected dependencies are scheduled.
        -- Dependencies outside this subgraph remain present throughout migration.
        UPDATE __gpupgrade_tmp_generator.__affected_views
        SET dependency_level = current_level
        WHERE view_oid IN (
            SELECT pending.view_oid
            FROM __gpupgrade_tmp_generator.__affected_views pending
            LEFT JOIN __gpupgrade_tmp_generator.__view_dependencies edge
              ON edge.depender = pending.view_oid
            LEFT JOIN __gpupgrade_tmp_generator.__affected_views prerequisite
              ON prerequisite.view_oid = edge.dependee
             AND prerequisite.dependency_level IS NULL
            WHERE pending.dependency_level IS NULL
            GROUP BY pending.view_oid
            HAVING count(prerequisite.view_oid) = 0
        );
        GET DIAGNOSTICS changed = ROW_COUNT;
        IF changed = 0 THEN
            RAISE EXCEPTION 'Cannot order dependent views: cycle among % affected views', remaining;
        END IF;
        remaining := remaining - changed;
    END LOOP;

    -- Use a unique, deterministic order and quote identifiers once for all
    -- consumers, including pg_get_viewdef(full_view_name::regclass).
    FOR dependent_view IN
        SELECT quote_ident(n.nspname) || '.' || quote_ident(c.relname) AS full_name,
               quote_ident(pg_catalog.pg_get_userbyid(c.relowner)) AS owner_name
        FROM __gpupgrade_tmp_generator.__affected_views affected
        JOIN pg_catalog.pg_class c ON c.oid = affected.view_oid
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
        ORDER BY affected.dependency_level, n.nspname, c.relname, c.oid
    LOOP
        output_order := output_order + 1;
        -- GP6 consumers drop in descending order and recreate in ascending order.
        INSERT INTO __gpupgrade_tmp_generator.__temp_views_list
        VALUES (dependent_view.full_name, dependent_view.owner_name, output_order);
    END LOOP;

    DROP TABLE __gpupgrade_tmp_generator.__view_dependencies;
    DROP TABLE __gpupgrade_tmp_generator.__affected_views;
END;
$$ LANGUAGE plpgsql;

SELECT __gpupgrade_tmp_generator.find_view_dependencies();

DROP FUNCTION __gpupgrade_tmp_generator.find_view_dependencies();
