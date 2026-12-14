-- Copyright (c) 2017-2023 VMware, Inc. or its affiliates
-- SPDX-License-Identifier: Apache-2.0

-- Generate repairs for the dropped-column-count cases covered by
-- CHECK_PARTITION_TABLE_DROPPED_COLUMN_REFERENCES in GPDB pg_upgrade.
-- This does not cover every incompatible physical partition layout.
-- Generation only reads catalogs; the returned SQL runs during initialize.

SET client_min_messages TO WARNING;

CREATE OR REPLACE FUNCTION __gpupgrade_tmp_generator.fix_het()
RETURNS VARCHAR AS
$function$
DECLARE
    leaf RECORD;
    partition_rule RECORD;
    source_storage RECORD;
    current_rule OID;
    partition_rank BIGINT;
    partition_address TEXT;
    partition_sql TEXT;
    exchange_sql TEXT;
    child_table TEXT;
    scratch_table TEXT;
    storage_options TEXT;
    extra_storage_options TEXT;
    swap_sql TEXT := '';
BEGIN
    FOR leaf IN
        SELECT cp1.childnamespace, cp1.childrelname, cp1.childrelowner,
               cp1.childruleid, cp1.parchildrelid AS childrelid, rp.parnamespace, rp.parrelname
        FROM (
            SELECT p.parrelid, rule.parchildrelid, rule.oid AS childruleid,
                   n.nspname AS childnamespace, c.relname AS childrelname,
                   c.relnatts AS childnatts,
                   sum(CASE WHEN a.attisdropped THEN 1 ELSE 0 END) AS childnumattisdropped,
                   r.rolname AS childrelowner
            FROM pg_catalog.pg_partition p
                JOIN pg_catalog.pg_partition_rule rule ON p.oid = rule.paroid AND NOT p.paristemplate
                JOIN pg_catalog.pg_class c ON rule.parchildrelid = c.oid AND NOT c.relhassubclass
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                JOIN pg_catalog.pg_attribute a ON rule.parchildrelid = a.attrelid AND a.attnum > 0
                JOIN pg_catalog.pg_roles r ON c.relowner = r.oid
            GROUP BY p.parrelid, rule.parchildrelid, rule.oid,
                     n.nspname, c.relname, c.relnatts, r.rolname
        ) cp1
        JOIN (
            SELECT p.parrelid, min(c.relnatts) AS minchildnatts, max(c.relnatts) AS maxchildnatts
            FROM pg_catalog.pg_partition p
                JOIN pg_catalog.pg_partition_rule rule ON p.oid = rule.paroid AND NOT p.paristemplate
                JOIN pg_catalog.pg_class c ON rule.parchildrelid = c.oid AND NOT c.relhassubclass
            GROUP BY p.parrelid
        ) cp2 ON cp2.parrelid = cp1.parrelid
        JOIN (
            SELECT c.oid, n.nspname AS parnamespace, c.relname AS parrelname,
                   c.relnatts AS parnatts,
                   sum(CASE WHEN a.attisdropped THEN 1 ELSE 0 END) AS parnumattisdropped
            FROM pg_catalog.pg_partition p
                JOIN pg_catalog.pg_class c ON p.parrelid = c.oid AND NOT p.paristemplate AND p.parlevel = 0
                JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                JOIN pg_catalog.pg_attribute a ON c.oid = a.attrelid AND a.attnum > 0
            GROUP BY c.oid, n.nspname, c.relname, c.relnatts
        ) rp ON rp.oid = cp1.parrelid
        WHERE NOT (rp.parnumattisdropped = 0 AND rp.parnatts = cp1.childnatts) AND
              NOT (rp.parnumattisdropped > 0 AND cp2.minchildnatts = cp2.maxchildnatts AND
                   (rp.parnatts = cp1.childnatts OR cp1.childnumattisdropped = 0)) AND
              NOT (rp.parnumattisdropped > 0 AND cp2.minchildnatts != cp2.maxchildnatts AND
                   cp2.minchildnatts < rp.parnatts AND cp1.childnumattisdropped = 0) AND
              NOT (rp.parnumattisdropped > 0 AND cp2.minchildnatts != cp2.maxchildnatts AND
                   cp2.minchildnatts >= rp.parnatts)
        ORDER BY rp.oid, cp1.parchildrelid
    LOOP
        partition_sql := '';
        exchange_sql := '';
        current_rule := leaf.childruleid;

        -- Follow rule OIDs, rather than unqualified relation names: identical
        -- partition table names can occur in different schemas.
        WHILE current_rule <> 0 LOOP
            SELECT rule.paroid, rule.parparentrule, rule.parname,
                   rule.parisdefault, rule.parruleord, p.parkind
            INTO partition_rule
            FROM pg_catalog.pg_partition_rule rule
                JOIN pg_catalog.pg_partition p ON p.oid = rule.paroid
            WHERE rule.oid = current_rule;

            IF NOT FOUND THEN
                RAISE EXCEPTION 'Cannot find partition rule %', current_rule;
            END IF;

            IF partition_rule.parname <> '' THEN
                partition_address := quote_ident(partition_rule.parname);
            ELSIF partition_rule.parkind = 'r' AND NOT partition_rule.parisdefault THEN
                -- Rule positions can have gaps. RANK counts non-default
                -- siblings, as pg_partitions.partitionrank does.
                SELECT count(*) + 1 INTO partition_rank
                FROM pg_catalog.pg_partition_rule sibling
                WHERE sibling.paroid = partition_rule.paroid
                  AND sibling.parparentrule = partition_rule.parparentrule
                  AND NOT sibling.parisdefault
                  AND sibling.parruleord < partition_rule.parruleord;

                partition_address := 'FOR (RANK(' || partition_rank || '))';
            ELSE
                RAISE EXCEPTION 'Cannot read partition name or rank for rule %', current_rule;
            END IF;

            IF current_rule = leaf.childruleid THEN
                exchange_sql := ' EXCHANGE PARTITION ' || partition_address;
            ELSE
                partition_sql := ' ALTER PARTITION ' || partition_address || partition_sql;
            END IF;
            current_rule := partition_rule.parparentrule;
        END LOOP;

        child_table := quote_ident(leaf.childnamespace) || '.' || quote_ident(leaf.childrelname);
        SELECT c.relstorage, c.reloptions, ao.blocksize, ao.compresstype
        INTO source_storage
        FROM pg_catalog.pg_class c
        LEFT JOIN pg_catalog.pg_appendonly ao ON ao.relid = c.oid
        WHERE c.oid = leaf.childrelid;

        -- GP6 INCLUDING STORAGE copies AO compression/checksum and live-column
        -- encodings, but omits blocksize, explicit row orientation and heap
        -- storage. Supply the missing options so execution-session defaults
        -- cannot change the leaf's storage. Do not duplicate copied options.
        IF source_storage.relstorage IN ('a', 'c') THEN
            storage_options := 'blocksize=' || source_storage.blocksize;
            IF source_storage.relstorage = 'a' THEN
                storage_options := storage_options || ', orientation=row';
            END IF;
            -- An empty compresstype means no compression; INCLUDING STORAGE
            -- skips it, which would otherwise inherit the session default.
            IF source_storage.compresstype = '' THEN
                storage_options := storage_options || ', compresstype=none';
            END IF;
        ELSE
            storage_options := 'appendonly=false';
        END IF;

        -- Preserve other relation options, such as heap fillfactor, that LIKE
        -- does not copy. Quote their values independently of SQL string syntax.
        SELECT string_agg(quote_ident(split_part(option, '=', 1)) || '=' ||
                          quote_literal(substr(option, strpos(option, '=') + 1)),
                          ', ' ORDER BY option)
        INTO extra_storage_options
        FROM unnest(source_storage.reloptions) AS option
        WHERE split_part(option, '=', 1) NOT IN
              ('appendonly', 'orientation', 'blocksize', 'checksum', 'compresslevel', 'compresstype');
        IF extra_storage_options IS NOT NULL THEN
            storage_options := storage_options || ', ' || extra_storage_options;
        END IF;

        -- Exchanged-in indexes keep their generated names. A distinct scratch
        -- name per leaf prevents those indexes colliding on the next exchange.
        scratch_table := '__gpupgrade_tmp_executor.' || quote_ident('scratch_table_' || leaf.childrelid);
        swap_sql := swap_sql ||
            E'\nCREATE TABLE ' || scratch_table || ' (LIKE ' || child_table ||
            ' INCLUDING CONSTRAINTS INCLUDING DEFAULTS INCLUDING INDEXES INCLUDING STORAGE)' ||
            ' WITH (' || storage_options || ');' ||
            E'\nALTER TABLE ' || scratch_table || ' OWNER TO ' || quote_ident(leaf.childrelowner) || ';' ||
            E'\nINSERT INTO ' || scratch_table || ' SELECT * FROM ' || child_table || ';' ||
            E'\nALTER TABLE ' || quote_ident(leaf.parnamespace) || '.' || quote_ident(leaf.parrelname) ||
            partition_sql || exchange_sql || ' WITH TABLE ' || scratch_table || ';' ||
            E'\nDROP TABLE ' || scratch_table || E';\n';
    END LOOP;

    IF swap_sql <> '' THEN
        -- The executor schema must outlive the generator's temporary schema.
        swap_sql := $sql$
SET gp_enable_exchange_default_partition = on;
SET optimizer_enable_ctas = off;
CREATE SCHEMA __gpupgrade_tmp_executor;
$sql$ || swap_sql || $sql$
DROP SCHEMA __gpupgrade_tmp_executor CASCADE;
RESET gp_enable_exchange_default_partition;
RESET optimizer_enable_ctas;
$sql$;
    END IF;
    RETURN swap_sql;
END;
$function$ LANGUAGE plpgsql;
SELECT __gpupgrade_tmp_generator.fix_het();
