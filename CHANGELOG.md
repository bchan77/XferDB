# Changelog

All notable changes to XferDB are documented here.

## [Unreleased]

## [1.4.0] - 2026-12-11

Reshape data on the way: rename tables and columns, leave columns out, copy only some rows, and
mask or change values (sha256, sha512, null, default, set), from the CLI, the config file or a
table's page in the web UI (#106). Also new: MariaDB as a source and target, AWS IAM sign-in for
RDS and Aurora, a migration summary that compares source and target object by object, several
workers per MongoDB collection, and Oracle 19c live mining from the root container (beta).
Migrations are 2-4x faster on disks with slow fsync, and many PostgreSQL schema cases now migrate:
partitioned and inherited tables, generated and identity columns, user-defined types, standalone
sequences. A `--tables` run with `--recreate-schema` from PostgreSQL to PostgreSQL no longer
empties the tables it didn't select (#338).

Upgrading from 1.3.0 needs no configuration changes, but three things behave differently:
- a config file that fails to load now stops `migrate` and `project create`, where it used to be
  silently ignored (#260);
- a `--tables` run skips, with a warning, a foreign key to a table it didn't select and that isn't
  on the target, instead of failing (#257);
- the state directory now holds `state.db-wal` and `state.db-shm` next to `state.db`; copy them
  together while the server runs (#274).

### Added
- **`sha512` masking rule** (#278). `--transform users.email=sha512`, `{"users": {"email": "sha512"}}` in
  `transforms`, or *sha512 (mask)* in the Values tab's rule picker. It works like `sha256`, but the
  output is the value's 128-character hex SHA-512, and a shorter `varchar(n)`/`char(n)` column is made
  128 wide. It's text columns only, and validation applies it to the source before comparing.
- **Reshape a table from the web UI** (#106). A table's page has a *Reshape on the way* card with
  three tabs:
  - **Rows**: the row filter (SQL, or a query document for MongoDB).
  - **Columns**: the table's name on the target, and each column's *Copy* box and new name.
  - **Values**: each column's rule (sha256, null, default, set).

  It saves the same `transfer_config` settings the CLI flags and the config file use. The table
  page's source/target comparison now reads a renamed table under its new name and compares the
  target with the source as reshaped, so left-out, masked or renamed columns aren't reported as
  differences.
- **Rename tables and columns on the way** (#106).
  - **Setting it:** `xferdb migrate --rename-table users=customers --rename-column users.email=mail`
    (repeat each flag as needed; names are the source's). In a project's transfer settings or a run's
    request body, the keys are `rename_tables` (`{"users": "customers"}`) and `rename_columns`
    (`{"users": {"email": "mail"}}`).
  - **What follows the new names:** the target's tables, columns, primary keys, indexes, foreign keys
    (both the referencing columns and the referenced table and columns) and CHECK expressions. Rows are
    renamed as they are written, so it works for every source and target, MongoDB included.
  - **Validation and the summary** pair each source table and column with its new name, so a renamed
    table passes L2 and L3 and isn't reported missing. Progress and validation results keep the
    source's table names.
  - **Refused:** a name that matches no copied table or column (an excluded column counts as not
    copied), an empty name, two tables or two columns of a table ending up with the same name, and
    `--live`.
  - **pg_dump:** a renamed PostgreSQL-to-PostgreSQL run builds its schema through the adapters
    instead of pg_dump.
- **Change values on the way** (#106). `xferdb migrate --transform users.email=sha256 --transform
  users.nick=default:anon` (repeat per column), or `transforms` (`{"users": {"email": "sha256"}}`) in a
  project's transfer settings or a run's request body. The rules:
  - `sha256`: masks a text value as its hex SHA-256, unsalted. The same value always gives the same hash,
    so a masked column can still be joined or grouped by. A shorter `varchar(n)`/`char(n)` column is
    made 64 wide.
  - `null`: blanks the column.
  - `default:<value>`: replaces only NULLs.
  - `set:<value>`: replaces every value.

  The engine applies the rules to each batch, so they work for every source and target, MongoDB
  included. Validation applies them to the source before comparing, so a transformed table still
  passes L2, and L3 shows masked values, not the originals. Foreign keys and CHECK constraints that use
  a transformed column are left out of the target. Refused before the copy:
  - a primary key column;
  - `sha256` on a column that isn't text;
  - `null` on a NOT NULL column;
  - `default`/`set` on a column in a unique index;
  - `--live`.
- **Copy only some rows** (#106). `xferdb migrate --where "orders: created_at >= '2024-01-01'"` (repeat per
  table; with a single `--tables` table the `table:` part can be left out), or `row_filters`
  (`{"orders": "status = 'active'"}`) in a project's transfer settings or a run's request body, copies only
  the rows a SQL condition matches. The condition is in the source's own SQL and is applied wherever the
  table is read, so counts, the ETA, PK-range segments and validation all see the same rows. A
  semicolon, a comment or an unbalanced quote or parenthesis is refused, and each condition is checked
  with a `COUNT(*)` before the copy. PostgreSQL, YugabyteDB, MySQL/MariaDB, Oracle and SQLite sources.
  A MongoDB source takes a query document in Extended JSON instead, such as
  `--where 'orders: {"status": "active", "at": {"$gte": {"$date": "2024-01-01T00:00:00Z"}}}'`. Not live migrations.
- **Leave columns out of a migration** (#106). `xferdb migrate --exclude-columns users.ssn,users.password_hash`,
  or `exclude_columns` (`{"users": ["ssn"]}`) in a project's transfer settings or a run's request body,
  copies a table without those columns: the target table is created without them, their values are
  dropped from every batch before it is written, and validation doesn't compare them. Indexes,
  foreign keys and CHECK constraints that use an excluded column are left out with it. A primary key
  column can't be excluded, and a table or column name that matches nothing fails the run before it
  copies anything. The target table is made without the columns only when XferDB creates it, so run
  with `--recreate-schema` when the list changes. Not available for live migrations yet.
- **AWS IAM sign-in for RDS and Aurora (PostgreSQL and MySQL).** A source or target can sign
  in with `auth_method: aws_iam` instead of a password. Each new connection gets a token
  signed with the AWS credentials the XferDB server finds: environment variables, a profile,
  web identity (EKS), or an instance or task role. Tokens expire after 15 minutes, so a long
  migration keeps working. The region is `aws_region`, else the one the RDS endpoint names,
  else `AWS_REGION`.
  - **TLS:** RDS only accepts IAM sign-ins over TLS, so these connections use it. PostgreSQL's
    `ssl_mode` defaults to `require`. MySQL uses TLS without checking the certificate unless
    `ssl_mode` is `verify-full` or `verify-ca`.
  - **CLI:** `project create --source-auth aws_iam [--source-aws-region R]`, and the same for
    `--target-…`.
  - **Web UI:** an *Authentication* choice on the connection form.
  - **Refused sign-ins** say what RDS needs: `rds-db:connect`, IAM authentication turned on for
    the instance, and an IAM database user.
  - **pg_dump:** a PostgreSQL-to-PostgreSQL copy that uses IAM makes its schema through the
    adapters instead of pg_dump.
  - **Validation:** a password together with `aws_iam`, or `aws_iam` for any other database
    type, is refused (#107).
- **Oracle 19c live migration: mining from the root container** (beta, #196). On 19c a pluggable
  database can't run LogMiner, so an Oracle source can now have a *mining connection*: a common
  user (`C##...`) in `CDB$ROOT`. The stream mines there, adding the online and archived redo logs
  for each window itself, and keeps only the source PDB's changes (`SRC_CON_NAME`), while the copy
  and the row read-backs stay on the PDB connection. Set it with *Mining connection* in the Oracle
  source's settings, `xferdb project create --source-mining <DSN>`, or `mining_dsn` in
  `source_config` (a `PUT` without it keeps the stored one; `""` removes it). Readiness tries
  mining through it and says when it is on the wrong container or database or lacks a
  privilege, and on 19c without one, that one is needed. A non-CDB database adds the logs from
  the source connection. Tested on 23ai's root container; no 19c image to test with yet.
- **Several workers per MongoDB collection.** `--segment-workers` (the *Segment workers*
  setting) now works for MongoDB sources: a collection is cut into `_id` ranges of about equal
  size, from a sample of its `_id`s, and the ranges are copied at once, so the largest collection
  no longer copies alone with one reader at the end of a migration. Each range is checkpointed,
  so a resumed migration goes on from where each range stopped. Collections whose `_id`s are of
  several types are cut within each type. Measured with 2M documents (MongoDB 8.0 to PostgreSQL
  16): 2m 10s with one reader, 48s with 4 segment workers, 42s with 8 (#201).
- **MariaDB source and target.** A new adapter type, `mariadb` (`mariadb://`), runs the MySQL
  adapter. A `mysql://` URL that reaches a MariaDB server is handled as MariaDB too. Changes:
  - MariaDB's JSON (`LONGTEXT` with a `json_valid` check) is read as JSON.
  - `UUID`, `INET4` and `INET6` are mapped for PostgreSQL and MySQL, and kept on a MariaDB target,
    `--bulk-copy` included.
  - Expression defaults, which MariaDB reports unquoted, are translated instead of copied as text
    (a default reading a sequence, which isn't copied, is dropped).
  - `year(4)` maps to `smallint` on PostgreSQL.
  - The server's version is shown without MariaDB's `5.5.5-` prefix.
  - The web UI offers `mariadb` as a source and a target (#100).
- **Migration summary.** When a migration ends, XferDB compares the source and target object by
  object: schemas, tables, views, materialized views, primary keys, indexes, foreign keys,
  checks, triggers, sequences, functions, procedures, packages, types, extensions, events and
  synonyms. For each kind it shows how many the source and target have, and which of the
  source's the target lacks. Views, functions and triggers, which XferDB doesn't copy, are
  listed so you can recreate them. The summary also has the run's tables, rows, duration,
  indexes and constraints, and latest validation. It is a *Summary* card on the migration page
  (with *Compare again*), is printed by `xferdb migrate` when a run ends, is available as
  `xferdb summary [--names] [--refresh] [--json]` and `GET`/`POST /api/v1/migrations/:id/summary`,
  and is included in support bundles as `summaries.json`.
- **The largest tables are copied first.** Table workers take tables by row count, largest first,
  instead of in the order the source lists them, so a big table no longer starts last and runs
  alone while the other workers sit idle. Indexes and constraints are built in the same order (#203).
- **Choose the cutover's quiet time.** The *Cut over* dialog asks how long to watch the source
  for writes once drained (3 seconds by default, up to an hour; it starts from the last cutover's
  value), and so do *Cut over again* and *Cut over anyway*. On the CLI it is
  `xferdb cutover --quiet-wait 30s`; in the API, `quiet_seconds` in the body of
  `POST /migrations/:id/cutover` (400 outside 0–3600). A cutover's status reports the
  `quiet_seconds` it used. An invalid JSON body for that request is now refused (400) instead of
  being ignored.

- **Readiness measures a sharded MongoDB cluster's oplog window.** The shards' oplogs can't be
  read through `mongos`, so the *oplog window* check used to only remind you to check each
  shard. It now opens change streams 72, 24, 6 and 1 hours back through `mongos`, and reports
  how far back every shard's oplog still reaches, with a warning under 24 hours (#187).
- **Warning before MongoDB's oplog drops changes a live migration needs.** From a replica set,
  the migration page shows the oplog's window and how long is left before it drops changes the
  migration still needs (*Oplog window*, instead of *WAL held on source*), as does
  `xferdb migrate`. It warns once that is under an hour, or under a quarter of the window, for
  example while capture is stopped. Metrics: `xferdb_cdc_source_retained_seconds` and
  `xferdb_cdc_retention_left_seconds` (#186). Not yet on a sharded cluster, whose shards' oplogs
  can't be read through `mongos` (#187).

### Changed
- **README: supported and tested versions match the compatibility matrix** (#292). PostgreSQL 14 is
  deprecated as a target (end of life 2026-11-12) and stays supported as a source. MySQL lists source
  8.0, 8.4 and 9.7 and target 8.4. The 26.7 Innovation release is gone (end of life 2026-10-20), and
  8.0 is source only. MariaDB 10.11 is listed as a source, and the tested-pairs table has the
  matrix's 85 cases, including the MariaDB and Oracle ones.
- **One copy of the size and key helpers** (#276, step 1). The byte-size formatter that the five
  adapters, the support bundle, the live manager and the CLI each kept is now the `units` package,
  and the SQL sources' `pkInt64` is `adapters.PKInt64`. That's 10 copies and about 210 lines fewer.
  `PKInt64` also reads unsigned integers, which the old copies returned as 0. The support bundle's
  size line now reads "512 B" rather than "512 bytes", and sizes from 1 PB print as PB everywhere.
- **Migrations are about 2-4x faster on disks with slow fsync** (#274). The server's SQLite state file
  (`~/.xferdb/state.db`) now uses a write-ahead log with `synchronous=NORMAL` instead of SQLite's
  default rollback journal with `synchronous=FULL`. A migration commits its checkpoint and table
  progress after every batch. With the default settings each commit took several fsyncs, and on the k8s
  nodes those took most of a run's time: 2M rows pg16 → pg16 went from 176 s to 76 s (12 ms fsync),
  and from 385-430 s to 111-115 s (20-30 ms). The state directory now also holds `state.db-wal` and
  `state.db-shm` next to `state.db`; keep them together when copying the state while the server runs.
  A killed server loses no committed state. After an OS crash or power loss, the last few checkpoints
  can roll back, so a resumed migration repeats a few batches.

### Fixed
- **PostgreSQL to PostgreSQL: `--tables` with `--recreate-schema` no longer empties the tables it didn't
  select** (#338). The schema came from pg_dump's pre-data section, which covers every table, and `--clean`
  dropped and recreated tables outside the run, leaving them empty on the target while the run reported
  success. A run of some tables now creates only those tables. Runs of every table still use pg_dump.
- **`--tables` no longer fails a run over a foreign key to a table it didn't select** (#257). When the
  referenced table is neither in the run nor already on the target, the key is skipped instead of failing
  the migration after every row was copied. The skip is logged as a warning, recorded as a *skipped*
  step in the *Indexes & constraints* card, shown in `xferdb summary` and listed as missing on the target
  in the summary. Migrating the referenced table later creates the key.
- **PostgreSQL: a foreign key referencing a partitioned table no longer fails** (#320). With pg_dump
  making the schema, the post-data step left out pg_dump's `INDEX ATTACH` statements, which attach each
  partition's index to the partitioned table's. Without them the partitioned table's primary key and
  unique indexes stayed invalid, so a foreign key referencing it failed with
  `there is no unique constraint matching given keys for referenced table` (42830), and
  `ON CONFLICT` couldn't use them. The attaches now run, each with the key or index it completes:
  with the primary keys when a resume or a YugabyteDB target adds those first, and at the same stage
  of a live migration.
- **A resumed table copied by several workers goes on from where it stopped** (#290). With
  `--segment-workers` above 1, a table with an integer primary key kept no checkpoint, so
  `xferdb resume` copied it again from its first row. Each worker's key range now records its
  progress after every batch; a resume skips the finished ranges and continues the others from
  their last copied key. Tables without an integer primary key (copied by OFFSET) still start over.
- **PostgreSQL → PostgreSQL without pg_dump keeps each index as the source defines it** (#311).
  When XferDB made the schema itself (exclusions, transforms, renames, a schema plan, or no
  pg_dump), every index became a plain btree on its columns: a gist index on a `point` column
  failed (`data type point has no default operator class for access method "btree"`), and gin,
  brin, hash, partial, expression and `INCLUDE` indexes became different indexes (an index on
  expressions only was left out). The index is now created from the source's definition, with
  renamed columns renamed in it, and the source's extensions (`pg_trgm`, `btree_gist`, …) are
  created first; one the target can't create is logged. Other pairings keep plain indexes.
- **A MongoDB collection copied by several workers now applies the reshape rules** (#296). With
  `--segment-workers` above 1, the `_id`-range copy wrote documents as they were read: masking
  rules weren't applied (a masked column reached the target in clear text), excluded columns were
  copied, and table and column renames were ignored. It now writes through the same path as every
  other copy.
- **PostgreSQL without pg_dump: foreign keys of partitioned tables are created** (#318).
  PostgreSQL gives a partitioned table's foreign key the same name on each partition, and
  XferDB's catalog query matched constraints by name, so it read the key's columns once per
  partition and the target refused it (`foreign key referenced-columns list must not contain
  duplicates`). Foreign keys are now read from `pg_constraint`, one per constraint of the table.
- **PostgreSQL: the server image's own schemas are no longer migrated as data** (#317). Spilo and
  the KubeBlocks images built on it make `metric_helpers` (bloat and `pg_stat_statements` views)
  and `user_management` in every database. A whole-database source copied their tables, the
  pg_dump schema copy tried to recreate them over the target image's own version, and the
  source/target comparison reported their views as missing on the target. Like `pg_catalog`, they
  are now left out of the table listing, the object comparison on both sides and pg_dump
  (`--exclude-schema`). A connection whose schema is set to one of them still migrates it.
- **The estimate checks statistics that call a table small** (#291). Statistics can be far
  behind the table: a server started on a restored data directory, or a bulk load InnoDB or
  autovacuum hasn't re-analysed yet. In nightly #661 a MySQL table of 50,000 rows was estimated at
  18. Statistics under 10,000 rows are now checked with a count that reads at most 10,001 rows
  (`adapters.BoundedCounter`, MySQL/MariaDB and the PostgreSQL family). Under that, the count is
  used (`rows_from: count`); at it, the table is counted in full. Statistics found out of date add
  a `stale_statistics` warning, and their bytes are dropped as just as old. Large tables keep
  their statistics alone. On k8s (MySQL 8.4, PostgreSQL 17) a 50,000-row table with statistics
  saying 18 was estimated at 18 on main and at 50,000, with the warning, on this branch, for
  about 50 ms more.
- **`xferdb migrate` no longer waits 30 s for a summary that isn't coming** (#285). After a run
  that a server restart interrupted, the CLI polled the summary for its source/target comparison
  for 30 s, though the new server never takes one. The summary now says whether a comparison is
  still to come (`objects_pending`), and the CLI stops waiting when it isn't: on k8s the client
  exited 0.02 s after the restart instead of 30 s, printing the run's numbers and how to take a
  comparison (`xferdb summary --refresh`). A server older than the field is waited on as before.
  The web UI's *Summary* card, which showed "Comparing the source and target…" for good, says
  no comparison was taken and stops asking.
- **MySQL/MariaDB: a table copied with one reader pages by primary key, not OFFSET** (#323). With one
  segment worker (the default), each batch was read with `LIMIT n OFFSET m` and no `ORDER BY`, so every
  page re-read all the rows before it, and rows had no fixed order between pages. A table whose primary
  key is integer or `char`/`varchar` columns, composite keys included, is now read by key range in key
  order, and its checkpoints hold the last key. Other keys (decimal, temporal, binary) and tables with
  no primary key still page by OFFSET. 2.5M rows from MySQL 8.4 to PostgreSQL 17 took 29 s instead of
  6 min 59 s.
- **PostgreSQL: a table other tables `INHERITS` from no longer gets their rows** (#313). The
  parent was read without `ONLY`, so its copy also carried every child's rows, which were then
  copied again into the children: the target's parent held them twice and validation failed
  (`row counts differ: source has 100000, target has 200000`). An inheritance parent is now read
  with `ONLY`, in the copy and in validation.
- **PostgreSQL: partitioned tables are migrated once, through their root** (#310). A partitioned
  table was copied as its root and again as each partition. With pg_dump's schema every row
  landed twice and the partition's primary key failed (`could not create unique index
  "login_events_p0_pkey"`); with XferDB's schema the target got the data twice, in the root and
  in a plain table per partition. Partitions are no longer listed as tables of their own (the
  root reads all their rows), the root's size is its partitions', and a live migration publishes
  their changes under the root's name (`publish_via_partition_root`, PostgreSQL 13+).
- **PostgreSQL: tables keyed by `GENERATED ALWAYS AS IDENTITY` migrate** (#306). With pg_dump's
  schema the target column is `ALWAYS`, as on the source, and every batch was refused
  (`cannot insert a non-DEFAULT value into column "id"`). Inserts now say
  `OVERRIDING SYSTEM VALUE`, so the source's keys are kept. A live migration's applied update no
  longer sets key columns to the value they already have, which such a column also refused.
- **PostgreSQL: tables with generated columns migrate** (#305). A table with a
  `GENERATED ALWAYS AS (...) STORED` column failed on a PostgreSQL target: with pg_dump's schema
  every batch was refused (`cannot insert a non-DEFAULT value into column "total"`, or with
  `--bulk-copy` `column "total" is a generated column`), and when XferDB made the schema the
  expression became a DEFAULT (`cannot use column reference in DEFAULT expression`). Such columns
  are now created as generated columns and left out of the writes, so the target computes them.
  MySQL and SQLite targets get a plain column holding the copied values, as before.
- **PostgreSQL to PostgreSQL: columns of user-defined types migrate** (#304). When XferDB made
  the target schema itself (no pg_dump on the server's host, or a project with exclusions,
  transforms or renames), a column whose type is a domain, enum, composite or range failed
  CREATE TABLE with `type "core.country_code" does not exist`. Those types (and the types they
  use) are now created on the target first, with a domain's default, NOT NULL and checks; ones
  the target already has are kept.
- **PostgreSQL to PostgreSQL: columns that default to a standalone sequence migrate** (#301). A
  default such as `nextval('audit.change_log_seq')` on a sequence the column doesn't own (not
  serial, not identity) failed CREATE TABLE with `relation "audit.change_log_seq" does not exist`
  whenever XferDB made the target schema itself (no pg_dump on the server's host, or a project
  with exclusions, transforms or renames). The sequence is now created on the target first.
  After the copy it is set to the source's value, on both paths: with pg_dump the migration
  succeeded but left the sequence at its start, so the next insert on the target hit a duplicate
  key.
- **Web UI: a way back from a table's page** (#300). The table page (column types and *Reshape on
  the way*) had only the small breadcrumb at the top, out of view by the time you reached the
  Reshape card, so after **Save reshaping** the browser's Back button was the only way out. The
  page header now has **← Back to tables** (*collections* for MongoDB), like the Settings page,
  and the "Saved" message has a **Back to tables** button next to it.
- **Resuming past a schema change no longer pauses again at the same change** (#294). Apply keeps
  running for one more second after a live migration pauses at a schema change, and it checks for
  the accepted change only every 500 ms. A Resume in that window was taken for a new change: the
  migration paused again at the change just accepted, and needed a second Resume. A change at or
  below the accepted one no longer pauses the migration or stops a cutover.
- **Resuming a crashed PostgreSQL to PostgreSQL migration no longer duplicates rows** (#288). With
  pg_dump's schema the tables get their primary keys only after the copy, so the rows a resumed
  table copied again were inserted a second time, and the resumed run then failed building the key
  (`could not create unique index ... (23505)`). A resume now adds the primary keys before it copies,
  and the repeated rows replace themselves.
- **`xferdb resume` waits for the validation it starts** (#281). Resuming a failed or cancelled
  migration now follows the validation the server runs when the copy completes, as `xferdb migrate`
  does: it prints each table's result and the summary, and exits non-zero if a table fails. Before,
  it returned as soon as the copy finished, so a script got exit 0 with no result, and stopping the
  server afterwards cut the validation off ("interrupted by server restart"). With the run's
  validation set to `off` it doesn't wait. A validation from before the migration failed
  (`per_table` mode) isn't mistaken for the new one.
- **The CLI no longer waits forever on a server that died** (#280). `xferdb migrate`, `resume`,
  `validate`, `cutover` and the live views kept retrying the server once a second, with no end. Now:
  - **A server that stays unreachable:** they give up after 30 s, saying so, with exit 1.
  - **A server that restarted:** it has no progress for the run and marks it failed, so they report
    "migration … failed (interrupted by server restart)" and point at `xferdb resume`.
- **A state path containing `?`, `#` or `%` opened the wrong file** (#274). The SQLite driver read a
  `?` in the path as the start of its options. These characters are now escaped.
- **A sharded MongoDB live migration whose stream is lost now fails, instead of restarting capture
  forever.** Through `mongos`, the check for a lost stream read too briefly and never saw the
  shards' *ChangeStreamHistoryLost*. So once capture had been down longer than a shard's oplog
  window, capture failed on every restart while the migration stayed in streaming. The check
  now waits for every shard to answer (#243).
- **A live migration from MongoDB or Oracle no longer fails when capture restarts after a long
  run.** While capture wasn't running, even for a moment (a crash and its restart, a server
  upgrade), XferDB checked whether the source still had the changes from where the stream
  *began*, not from where capture resumes. Once the migration had run for longer than the
  oplog window (or Oracle's redo retention), any capture restart failed it as lost. It now checks
  from capture's queue and confirmed position. When a stream really is lost, the error names
  the source's change log (`oplog from …`, `redo from …`) instead of PostgreSQL's replication
  slot (#240).
- **MongoDB: no more empty columns for the fields inside an object kept whole.** When a field holding
  an object is stored as one `jsonb` column (the analyzer's default) or skipped, its sub-fields no
  longer get target columns of their own. Their values were in the parent's column, so those columns
  were NULL in every row. Only a flattened field's children become columns, at any depth. Live
  migrations follow the same columns (#270).
- **`--bulk-copy` of JSON to MySQL.** A table with a JSON column (a PostgreSQL `json`/`jsonb`,
  or a MySQL/MariaDB JSON) failed `--bulk-copy` to a MySQL target: "Cannot create a JSON value
  from a string with CHARACTER SET 'binary'". JSON columns are now loaded as text (#254).
- **PostgreSQL `time` to MySQL.** Copying a PostgreSQL or YugabyteDB `time` column to a MySQL
  or MariaDB target failed every row with "year is not in the range [1, 9999]: 0". With
  `--bulk-copy` it was written as a datetime. A time of day is now written as `TIME` text (#252).
- **Unsigned integers from MySQL to PostgreSQL.** A MySQL table with an unsigned integer column
  failed `CREATE TABLE` on a PostgreSQL or YugabyteDB target (`syntax error at or near
  "unsigned"`). Each unsigned integer now maps to the next wider type, so its largest value fits:
  `tinyint unsigned` to `smallint`, `smallint`/`mediumint unsigned` to `integer`, `int unsigned`
  to `bigint`, `bigint unsigned` to `numeric(20)`. Unsigned `decimal`, `float` and `double` map as
  their signed type (#249).
- **A config file that can't be loaded now stops `migrate` and `project create`.** They read
  their defaults (`defaults.tables`, batch size, workers, bulk copy) from the file, but dropped
  a file that failed to load: a YAML error, an invalid value, or an unset `${VAR}` in any
  project. So a run limited to some tables copied every table, with no message. They now fail
  with the file and the reason, as `xferdb config validate` does, and so does a `--config` path
  that doesn't exist. No config file at all is still fine (#260).
- **`postgresql://` connection strings** are accepted, as are `type: postgresql` and `type: sqlite3`
  in a config file; they were refused as an unknown scheme, or passed validation and then had no
  adapter. A config-file DSN whose scheme XferDB doesn't know now fails when the config loads,
  naming the scheme, instead of at preflight as `unsupported source adapter ""`. A project that
  isn't on the server and can't be read from an invalid config file now says why, instead of only
  "not found". The list of supported adapters in these errors is sorted (#258).
- **Live migration from MongoDB to MySQL no longer stops on a numeric `_id`.** When a
  collection's `_id` mixes numbers with strings or ObjectIds, it becomes a text column. A
  delete or key update by a numeric `_id` then made MySQL compare the column numerically and
  fail with "Truncated incorrect DOUBLE value", leaving the migration stuck in catch-up. An
  integer key compared with a string column is now bound as text (#237).
- **An Oracle live migration that hits a change LogMiner can't decode now fails.** A change
  LogMiner mines as UNSUPPORTED (such as a native JSON column added mid-stream) or a
  "Dictionary Mismatch" row can't be got past by retrying, but capture was restarted with
  backoff forever while the migration stayed *in progress / streaming*, and a cutover waited at
  *drain* indefinitely. Such errors are now marked permanent: the worker isn't restarted, the
  migration fails with the error and its stream is torn down, and a running cutover stops with
  the same message (#228).
- **Reruns into a target that already has foreign keys now work.** With *recreate schema*, MySQL
  refused to drop a table another table's foreign key references; with *truncate*, MySQL and
  PostgreSQL both refused to empty it, and rows copied before their parent rows were refused.
  A truncate rerun now drops the foreign keys between the migrated tables before emptying them
  and recreates them after the copy, as a first run does. Foreign keys the source doesn't have
  are left alone. On MySQL, the drop and the truncate run with foreign key checks off (#192).
- **A PostgreSQL table whose name contains a dot no longer migrates the wrong table.** XferDB
  names a table outside the connection's schema `schema.table`, so `public."orders.2024"` was
  read as table `2024` in schema `orders`. The migration failed outright, or, when such a table
  existed, copied it instead and passed validation. Preflight and the migration now refuse
  tables (and schemas, other than the connection's own) whose names contain a dot, naming
  them, so they can be renamed. This applies to YugabyteDB sources too (#177).
- **Oracle live migrations no longer lose changes to tables LogMiner can't decode.** On 23ai,
  LogMiner reports every change to a table with a native `JSON` column as *UNSUPPORTED*, and the
  stream skipped those rows: it looked healthy, but nothing was applied for those tables. Such a
  change now fails the migration, naming the table and LogMiner's reason. Readiness also fails
  these tables up front ("column types LogMiner can decode"), so leave them out or migrate them
  offline.

## [1.3.0] - 2026-11-20

Oracle as a migration source (copy and live, beta), live migration from MongoDB (beta), and
failed migrations that resume where they stopped; identity columns carried over, validation in
parallel, and many YugabyteDB index and constraint fixes. Upgrading from 1.2.0 needs no
configuration changes, but two things behave differently: `xferdb migrate` now runs with the
project's saved transfer settings unless a flag, `XFERDB_*` variable or config file sets them
(#172), and identity / auto-increment columns are created as such on the target (#194).

### Added
- **Support bundles tell what happened, in order.** A bundle now has `timeline.json` (migrations,
  tables with their errors, post-schema steps, schema overrides, progress phases, validations and
  warning/error log lines, in time order), `logs.jsonl` (the server keeps its last 20,000 log
  lines in memory, credentials masked, so a bundle has the log without `--log-file`; successful
  HTTP requests are left out), each migration's run settings and post-schema steps, progress
  samples, validation results, the schema plan for every source type (it held only MongoDB's) and a
  `README.txt`. A failed table's error is now saved (`migration_tables.error`, `error` in the
  migration's tables) and shown on a finished migration's page; before, it was only in the log.
- **Resume a failed or cancelled migration.** A snapshot migration that failed (including one
  interrupted by a server restart) or was cancelled can be resumed from the migration page's
  *Resume* button, `xferdb resume [--table-workers N]` or `PATCH /api/v1/migrations/:id
  {"action":"resume"}`. It runs again under the same id and settings: completed tables are skipped,
  the others continue from their checkpoints, nothing on the target is dropped or truncated (even
  with *Recreate schema*), COPY mode is off, and post-schema runs only the indexes and constraints
  not yet created. A live migration can't be resumed this way (its stream is gone).
- **Index and constraint progress after the copy.** The post-schema phase now records every index,
  foreign key and check constraint as a step with its start, end, attempts and any error
  (`GET /api/v1/migrations/:id/schema-steps`, kept after the run), logs each with its duration
  (`migration.post_schema_step`), and the migration page shows what is running and for how long
  ("12/52 done · index orders_customer_ix on orders, 3m10s") plus an *Indexes & constraints* card
  listing every step, running and failed first, then the slowest.
- **Schema and database pickers for every connection type.** PostgreSQL, YugabyteDB and Oracle
  connections get a *Load schemas* button that offers the database's schemas as suggestions in
  the Schema field, which stays free text so a target can name a new schema (Oracle: the schemas
  holding tables, Oracle's own left out), and MongoDB
  connections a Database field with *Load databases* (admin, config and local left out; a
  database chosen there takes the place of the one in the URI). An empty field still means every schema (PostgreSQL source), each table's source schema
  (PostgreSQL target), the login's own schema (Oracle) or the URI's database (MongoDB). New
  endpoint `POST /api/v1/connections/schemas`; `/connections/databases` now takes MongoDB.
- **Live migration from Oracle (beta, #195).** Oracle 21c and 23ai can be the source of a live
  migration to PostgreSQL, YugabyteDB, MySQL or SQLite. Changes are read with LogMiner from inside
  the pluggable database (every edition has it), so nothing is created on the source. Each
  transaction's changed rows are read back as of its commit, so streamed rows arrive exactly as
  copied ones. Readiness checks ARCHIVELOG mode, supplemental logging, the LogMiner and flashback
  privileges, primary keys, and on 21c `archive_lag_target` (21c mines archived logs only, so it is
  that far behind; 23ai streams within seconds). A stream that falls behind across an `ALTER TABLE`
  fails rather than skip what it can't decode. 19c, which mines from the root container, is #196.
  See `docs/LIVE_MIGRATION.md`.
- **Oracle as a migration source (#190).** Oracle 12c and later (tested on 21c XE and 23ai Free)
  can be migrated to PostgreSQL, YugabyteDB, MySQL or SQLite, through a pure-Go driver, so no
  Oracle client software is needed. A project reads one schema (the login's own unless *Schema*
  names another) and connects to a service name: `oracle://user:pass@host:1521/FREEPDB1`.
  Unquoted upper-case names arrive in lower case. Oracle's types map to their nearest equivalent
  on each target (`NUMBER(10)` to `bigint`, `DATE` to a timestamp, `CLOB` to text, ...), keeping
  `NUMBER` values exact; primary keys, plain indexes and foreign keys come along. The web UI offers
  `oracle` as a source type with a *Service name* field, and `xferdb list` now lists every adapter
  with what it can be used for. See the README's *Oracle* section.
- **Live migration from MongoDB (beta, #179).** A MongoDB 4.2+ replica set, or a sharded cluster
  through one `mongos`, can be the source of a live migration to PostgreSQL, YugabyteDB, MySQL or
  SQLite. Changes are read from a change stream, so nothing is created on the source. Documents
  go through the project's schema plan exactly as in the copy, and fields the plan doesn't know,
  also ones that first appear while streaming, land in `_extra`, so the stream never pauses for a
  schema change. Updates use the collection's post-images where it keeps them (6.0+), and are
  otherwise read back from the primary. A shard key change that moves a document between shards
  is applied as the one change it is. Readiness checks the topology, the version, that the login
  can open a change stream, and the oplog window; a stream whose resume point has left the oplog
  fails the migration. See `docs/LIVE_MIGRATION.md`.

### Changed
- **The migration page names its project.** It is headed by the project's name (the breadcrumb said
  only "Project" and the heading was the migration ID), with "Migration <id> · progress" under it,
  and the browser tab title names both.
- **Much faster single-worker copies and Oracle reads.** A table copied with one segment worker
  (the default) was read with `OFFSET`, which makes the source skip every earlier row for each
  batch, so its cost grew with the square of the table's size. It is now read by primary key
  ranges when the source can page by key (PostgreSQL, YugabyteDB, Oracle); MySQL and SQLite
  sources, and tables without a primary key, still use `OFFSET`, and a migration started
  before this change resumes the way it began. Oracle reads also fetch 1,000 rows per round trip
  instead of the driver's 25 (a DSN can set `PREFETCH_ROWS`), and native `JSON` columns are read
  as text, as a CLOB only for documents over 4,000 bytes, instead of one fetch per value. One
  worker copying a 1M-row Oracle table with two JSON columns went from ~39s to 0.6s per
  10,000-row batch.
- **Validation runs tables in parallel and reads both sides at once (#200).** `after` mode and
  *Validate now* validate as many tables at once as the migration's table workers, largest first
  (`per_table` already did; for *Validate now* / `xferdb validate`, the project's `table_workers`,
  else the count the migration ran with, now saved with every migration); L2 reads a table's source and target concurrently instead of one
  after the other; and a MongoDB source is read through one cursor rather than a sorted `find`
  per batch (#202, validation only). Once no whole table is left to start, idle workers help with
  a large one (500k+ rows keyed by one integer column, a MongoDB numeric `_id` included): it is
  read in key-range parts of ~250k rows that any worker can take, and the parts' fingerprints add
  up to the table's. YugabyteDB tables are always read in one pass. Results are unchanged. The
  progress step `reading_source` / `reading_target` is now a single `reading` step.

### Fixed
- **A migration paused when the server restarted can be resumed.** On startup the server failed
  only pending and running migrations ("interrupted by server restart"); a paused one stayed
  paused with no engine behind it: Resume answered 409, Cancel 404, it blocked new migrations of
  its project, and its page repeated "Stats fetch failed: no stats collector for migration" every
  1.5 seconds. It is now failed like the others, so *Resume* continues it from its checkpoints. The
  migration page shows one stats error instead of a growing stack, switches to the finished view
  when the migration ends meanwhile, and shows a finished migration's own status rather than its
  last progress sample's (which showed *paused* with Pause/Cancel buttons).
- **YugabyteDB "Restart read required" no longer fails post-schema.** Creating an index on a table
  with rows can be aborted by YugabyteDB with `Restart read required (40001)`; such a statement (and
  a deadlock, 40P01) is now retried like a DDL conflict. An index whose build failed or was
  cancelled is left behind *invalid* (never used; a unique one enforces nothing), and creating it
  again used to keep it as if done: it is now dropped and rebuilt, on PostgreSQL too. The error no
  longer names the statement twice.
- **Create database no longer gives up after 10 seconds.** *Create database* (project settings and
  the connection editor) shared the 10-second timeout of *Load databases*. PostgreSQL 15+ copies the
  template database through the WAL and syncs it to disk, which took 13s on NFS-backed storage, and
  the timeout cancelled the statement (`57014`), so the database was never created. `CREATE
  DATABASE` now has 2 minutes; connecting is still limited to 10 seconds. If it does time out, the
  error says the database was not created.
- **Oracle foreign keys between differently declared NUMBER columns are created.** Oracle lets a
  foreign key column differ from the key it references (`NUMBER(19)` referencing an identity
  column, migrated as `bigint`; `NUMBER(19)` referencing `NUMBER(10)`). Mapped separately, one side
  became `numeric(19)` and the other `bigint`, and PostgreSQL/YugabyteDB refused the foreign key
  (`foreign key constraint ... cannot be implemented`, 42804). A `NUMBER` foreign key column now
  takes the type of the column it references (following chains of keys).
- **Index builds on YugabyteDB no longer hang for 15 minutes and fail.** Post-schema built indexes
  on several tables at once; YugabyteDB's online builds wait for each other's sessions until
  `yb_wait_for_backends_catalog_version_timeout`, then fail with `timed out waiting for postgres
  backends to catch up (XX000)`, even on an 80-row table. On a YugabyteDB target, indexes and
  constraints are now created one at a time, as pg_dump post-data already was.
- **Analyze no longer reports one type spelled two ways as a difference.** `varchar(10)` vs
  `character varying(10)`, `numeric(19)` vs `numeric(19,0)`, `timestamp(6)` vs `timestamp without
  time zone` and the like (an Oracle source against a PostgreSQL/YugabyteDB target showed them on
  almost every table) now compare equal (`analyzer.SameType`); only real differences are listed.
  A table's page now opens with what its badge summarises: every difference from the target table
  (source type → target type, with the suggestion), or that it matches or will be created
  (`GET /projects/:id/tables/:table` returns the table's `analysis`).
- **Post-schema DDL no longer fails on YugabyteDB with `TABLE_SCHEMA_CHANGE_IN_PROGRESS`.** Indexes
  and constraints were created table by table in parallel, so a foreign key (which also changes the
  table it references) could run while that table was getting its own indexes, which YugabyteDB
  refuses. Every index is now created before any constraint, no two statements run on one table at
  once, and a statement YugabyteDB refuses for another DDL still being verified is retried for up
  to two minutes.
- **Oracle tables with an XMLTYPE column can be migrated.** Reading one failed with
  `TTC error: received code … during response reading`, since the Oracle driver can't decode
  XMLTYPE; the column is now read as its serialized text (compact, not re-indented) and
  lands in an `xml` column as before.
- **An xml column can be written to a server built without libxml** (YugabyteDB 2025.2, for
  one), which refuses every XML value with `unsupported XML feature (0A000)`. A PostgreSQL or
  YugabyteDB target now checks once whether the server accepts XML and, if not, creates such a
  column as `text`, holding the same document.
- **A sharded MongoDB source no longer fails a table when a document moves shards during the copy.**
  Read through mongos while its shard key changed, a document could come back from both shards,
  side by side in `_id` order; when both copies landed in one batch, a PostgreSQL or YugabyteDB
  target's upsert failed with `ON CONFLICT DO UPDATE command cannot affect row a second time`
  (seen once in 15 runs of the matrix's `mongo80-sh-yb2026-live`). A batch now keeps the first
  copy of a repeated `_id` (numbers compared by value); a live migration's stream, started before
  the copy, replays the move.
- **Analyze no longer calls every table of a first migration incompatible.** A table the target
  doesn't have yet was an error (`INCOMPATIBLE · 1 ISSUE(S)` on every row of a new project), though
  the migration creates it. It is now status `new` (issue severity `info`), shown as
  *new · will be created*. Other badges name their first issue (`no column x on the target`,
  `amount: numeric vs double precision`) and list every suggestion on hover.
- **Identity and auto-increment columns arrived as plain columns (#194).** An Oracle or
  PostgreSQL identity column, a PostgreSQL `serial` and a MySQL `AUTO_INCREMENT` column now
  generate keys on the target too (`GENERATED BY DEFAULT AS IDENTITY` on PostgreSQL and
  YugabyteDB, `AUTO_INCREMENT` on MySQL; a SQLite `INTEGER PRIMARY KEY` already does), so an
  application's inserts that leave the key out keep working after the switch-over. Once the
  rows are copied (at cutover for a live migration), each column's next value is set past the
  largest copied key and past the source's own next value. This also fixes PostgreSQL to
  PostgreSQL copies through `pg_dump`, whose identity sequences started over at 1. A MySQL target
  session now sets `NO_AUTO_VALUE_ON_ZERO`, so a copied key of 0 stays 0. MySQL allows only the
  first column of the primary key to be `AUTO_INCREMENT`; other identity columns stay plain there.
- **Interval columns failed validation unless both sides spelled them alike.** Validation now
  compares intervals as months, days and microseconds, so `P1Y2M` and PostgreSQL's
  `1 year 2 mons` match. A MySQL target, which has no interval type, gets `VARCHAR(64)` instead of
  a CREATE TABLE that failed.
- **The cutover's quiet check could miss writes still on their way (#181).** It waited a few
  seconds and then counted the changes capture had queued since the cutover point, but a change
  made during that wait could still be on its way to capture, and the check then passed and the
  cutover completed while the source was being written, leaving those writes behind. It showed
  on sharded MongoDB, whose `mongos` holds a change until every shard is past it; any source
  could do it under a slow enough network. The check now waits until capture has confirmed the
  source's position after the wait before counting.
- **Live migration readiness fails a table with a `DEFERRABLE` primary key (#176).** PostgreSQL
  can't identify a row by a deferrable key, so such a table has no usable replica identity, and
  once XferDB's publication included it every `UPDATE` and `DELETE` on it failed on the source
  (*cannot update table … because it does not have a replica identity and publishes updates*)
  until the live migration was cancelled. The readiness check passed it, since it read only the
  replica identity setting. A new check, *a primary key that isn't DEFERRABLE*, now fails it and
  names the key, so a live migration can't start with one. `REPLICA IDENTITY FULL` isn't offered
  as the fix: XferDB's upserts can't use the deferrable key the schema copy gives a PostgreSQL
  target either.
- **`xferdb migrate` uses the project's saved transfer settings (#172).** The CLI sent its own
  defaults for table workers, segment workers, async pipeline, OFFSET segments and accurate counts
  with every run, and the server takes any value it is sent as an override for that run, so the
  project's saved settings never applied: after `xferdb project create --table-workers 3` (as in
  the README's quick start), `xferdb migrate` still ran with 1 table worker. A setting is now sent
  only when a flag, an `XFERDB_*` environment variable or the config file gives it; otherwise the
  project's value is used, as the web UI's run form already did. Schema mode (`--recreate-schema`,
  `--truncate`) and `--bulk-copy` stay per run and are never taken from the project.

## [1.2.0] - 2026-11-09

Live migration (beta) and YugabyteDB as a database type of its own: copy a PostgreSQL or
YugabyteDB source and keep the target following it until a guided cutover. Upgrading from 1.1.0
needs no changes; projects that reach YugabyteDB as `postgres` keep working.

Live migration (#102) ships as a **beta**: labelled so in the web UI, the CLI and the README until it has run against real workloads.
How to use it, step by step: [docs/LIVE_MIGRATION.md](docs/LIVE_MIGRATION.md). `xferdb migrate --preflight --live` runs the live readiness checks from the CLI.

### Added
- **Hash-sharded YugabyteDB tables are copied by hash range, in parallel.** A table whose primary
  key starts with a `HASH` column was paged in key order, which YugabyteDB answers with a full scan
  and sort per page, so a large table copied slowly and one at a time. Such a table is now split
  into ranges of `yb_hash_code()` (which YugabyteDB reads efficiently), copied by the run's segment
  workers in parallel, each range checkpointed, so a resumed migration skips the ranges already
  done.
- **A live migration shows what its stream is doing.** Once the copy is done, each table in the
  migration page's list shows the inserts, updates and deletes the stream has applied to it and how
  long ago the last one was; *Applied* shows the rate over the last minute, and a line names the
  table last written to. The copy's cards are labelled *Initial copy*, *Copy elapsed*, *Copy rate*
  and *Rows copied*, so they aren't read as the stream's. The counts survive an apply restart
  (`activity.json` in the worker directory), so *Applied* no longer drops to 0 when apply is
  restarted. API: `live.apply.tables` and `live.changes_per_sec` in `GET /migrations/:id`; the CLI
  status line shows the rate. After a server restart, when the copy's live stats are gone, the page
  shows its recorded stats and table list instead of dropping them, so the per-table lines stay.
- **Leftover live migration streams are found and can be dropped.** A replication slot or
  publication named like a live migration's that no migration still running on this server owns
  (its cancel couldn't reach the source, the server stopped mid-teardown, or the migration was
  deleted) is a warning in the live readiness check and is listed under *Settings → Live
  Migration* with a *Drop* button; `xferdb leftovers [drop NAME]` and
  `GET`/`DELETE /api/v1/projects/:id/live-streams[/:name]` do the same. Never dropped
  automatically, since another XferDB server on the same source owns streams this one doesn't
  know, and never while a running migration owns it or its slot is in use.
- **Live migration from YugabyteDB (#158; beta).** A `yugabyte` source can now be migrated live, to
  any target. XferDB creates its replication slot with hybrid-time positions
  (`yb_lsn_type = HYBRID_TIME`), compares them with `yb_get_current_hybrid_time_lsn()` to tell
  when catch-up and cutover are done, and commits a heartbeat (one row per migration in a small
  `xferdb_heartbeat` table in the publication, never copied) right after recording a position, since
  an idle YugabyteDB stream doesn't advance on its own. Lag is reported in time (`behind_seconds`)
  rather than WAL bytes; sequences are read from the sequences themselves (YugabyteDB's
  `pg_sequences.last_value` is always NULL); dropping the slot waits out YugabyteDB's one-minute
  active window. The readiness check adds hybrid-time slot support and `CREATE` on the schema for
  the heartbeat table. The pg_dump schema copy now covers `yugabyte` sources and targets too
  (leaving out the heartbeat table), as it did for YugabyteDB reached as `postgres`.
- **YugabyteDB live migration: rows changed twice in one transaction.** The guide
  ([docs/LIVE_MIGRATION.md](docs/LIVE_MIGRATION.md)) lists the tserver gflag
  `cdc_enable_intra_transactional_before_image=true` (2025.2.4+) as a requirement when the
  application updates or deletes a row it already changed in the same transaction; without it
  capture stops at *Failed to get the beforeimage for tablet_id*. Readiness can't check it (SQL
  can't read gflags).
- **YugabyteDB adapter type (#158).** `yugabyte` is a source and target type of its own (web UI,
  `yugabyte://` DSNs, default port 5433), running the postgres adapter. Projects that reach
  YugabyteDB as `postgres` keep working unchanged. Its live readiness check shows what the source
  needs: replication commands
  enabled (`yb_enable_replication_commands`), a replica identity other than YugabyteDB's default
  `CHANGE`, and how long the tservers keep changes (`cdc_intent_retention_ms`) in place of WAL
  limits. A `postgres` project pointing at a YugabyteDB server is told to switch type.
- **Replica identity check (#158).** The live readiness check fails a table whose replica identity
  pgoutput can't use: `NOTHING` (on PostgreSQL, updates and deletes on it fail once it's
  published) or YugabyteDB's `CHANGE`, with the `ALTER TABLE … REPLICA IDENTITY DEFAULT` fix.
- **Live migration readiness check (#102, phase 1; beta).** The project settings page has a *Live
  Migration* section, and `POST /projects/:id/preflight` takes `{"mode": "live"}`, checking
  whether a PostgreSQL source can stream changes (wal_level, replication privilege, free slot
  and WAL sender, primary keys, publication permissions, WAL retention) and whether the target
  can apply them.
- **Live migration, streaming (#102, phase 2; beta).** A PostgreSQL source can now be migrated live:
  `POST /projects/:id/migrations` with `{"mode": "live"}`, `xferdb migrate --live`, or the run
  form's *Live migration* checkbox. XferDB creates a replication slot and publication, copies
  the tables while capturing every change made meanwhile, replays those changes (catch-up), and
  then keeps the target following the source (streaming). The server runs one capture and one
  apply process per live migration; they outlive a server restart, which reattaches to them, and
  are restarted when they fail. Pause stops applying while capture keeps queueing, so the source
  still frees its WAL. `GET /migrations/:id` reports `phase` and a `live` object (lag in changes,
  seconds and WAL bytes, queue size, worker errors); the migration page shows a phase strip and
  the lag, and `/metrics` has `xferdb_cdc_*` gauges. The live copy pages each table by its
  primary key up to the largest key at its start, so rows changing under it are never skipped.
  Unique indexes are added once catch-up is done; foreign keys, checks and triggers are left for
  cutover, which comes with phase 3 (until then a live migration streams until cancelled).
  Starting one runs the live readiness check first and refuses `data_only`, `truncate` and
  `schema_only`; cancelling or deleting it drops the slot and publication.
- **Live migration cutover (#102, phase 3; beta).** A streaming live migration is ended with *Cut over*
  in the web UI, `xferdb cutover`, or `POST /migrations/:id/cutover`. Stop writing to the source
  first; the cutover then applies every change up to the source's position, checks for a few
  seconds that no more changes to the migrated tables arrive, sets the target's sequences to the
  source's values (PostgreSQL targets), adds the foreign keys, checks and triggers held back so
  far, drops the replication slot and publication, and completes the migration, which is then
  validated by the project's settings. If changes keep arriving, the cutover stops and the
  migration keeps streaming: cut over again once writes have stopped, or with `ignore_writes`
  (`--ignore-writes`, *Cut over anyway*) to drain once more and leave later writes behind. A
  cutover interrupted by a server restart starts over. `xferdb migrate --live --until-streaming`
  returns once a migration is streaming, for scripts. Until this release a live migration
  streamed until cancelled.
- **Live migration: schema changes and WAL safety (#102, phase 4; beta).** A table's columns changing
  on the source (a column added, dropped or retyped, or the table renamed) pauses the live
  migration where the stream reaches the change: every change before it is applied, none after
  it, and the migration page (`live.schema_change` in the API) lists what changed. XferDB doesn't
  apply DDL; make the same change on the target, then *Resume* (or `xferdb resume`, new), which
  accepts it. Cutover is refused meanwhile. The migration page also shows the WAL the source
  keeps for the replication slot, with a warning when capture has been stopped for over a
  minute, the slot nears or passes `max_slot_wal_keep_size`, or the server's disk holding the
  change queue runs low; a slot PostgreSQL has invalidated, or that was dropped, fails the migration with the reason instead of retrying forever. New
  metrics `xferdb_cdc_source_retained_bytes` and `xferdb_cdc_schema_change_paused`.

### Fixed
- **Negative workers or batch size are refused.** A project's transfer settings accepted negative
  table workers, segment workers or batch size (the web UI's number fields also changed when
  scrolled over, which is how a `-75` got saved; a run treated it as the default). Creating or
  updating a project now rejects them, and a focused number field no longer changes when the page
  is scrolled.
- **Validation retries a table that failed on a transient database error.** YugabyteDB reports a
  read on a table whose schema just changed under the connection's cache (its indexes and
  constraints had just been added) as SQLSTATE 40001, *schema version mismatch*, an error to retry.
  The validator took it for a verdict: a YugabyteDB → YugabyteDB migration whose every row had
  copied failed validation on one table. A table that fails on 40001 (or a 40P01 deadlock) is now
  validated again, up to three more times, 1, 3 and 10 seconds apart.
- **A YugabyteDB target gets its primary keys before the copy, not after.** The pg_dump schema copy
  added primary keys with the rest of post-data, after the rows were in. YugabyteDB stores a
  table's rows in primary key order, so adding one to a loaded table rewrites the whole table (a
  1M-row table spent minutes in *post-schema*). On a `yugabyte` target the primary keys now go in
  right after the tables are created, while they are empty; the later post-data step skips them.
- **Tables gone from the source no longer stay in a project's table list, or in a run's total.** A
  project keeps a record of every source table with its last result; a table dropped from the
  source (or a project pointed at a new database) stayed listed forever, as *pending* in every
  later migration, and its rows were added to the migration's total, so progress stopped short of
  100% (48% for a fully copied run) and the ETA was too long. Each run now drops the records of
  tables the source no longer has, and a migration's row total counts only its own tables: those
  outside its scope are still listed, but no longer counted, so a `--tables` run also reaches 100%.
- **The live readiness check no longer hangs or hides results (#158).** Each check runs on its own
  with a 15-second limit per query: one the source fails or doesn't answer fails that check, and
  the others are still reported (before, the first failing query replaced every result with a
  single *source checks* error, after however long the source took). On YugabyteDB it no longer
  reads `pg_stat_replication`, which waits up to two minutes for a table only the first
  replication slot creates.
- **Re-running a PostgreSQL→PostgreSQL migration into an existing schema.** Without *Recreate
  schema*, a second run failed after copying its rows with `multiple primary keys for table ...
  are not allowed`: the post-data step (keys, indexes, constraints, triggers) stopped at the
  first object the target already had, while the pre-data step already skipped existing ones.
  Existing objects are now skipped in both.
- **Column defaults across databases.** A source column's default went into the target's
  `CREATE TABLE` exactly as the source wrote it, so the migration failed before copying a row
  whenever the target spoke another SQL dialect: PostgreSQL `now()`, `'x'::text` or
  `nextval(...)` on SQLite or MySQL. MySQL→MySQL failed as well, because MySQL reports string
  defaults unquoted (`DEFAULT new`). Defaults are now translated between dialects: literals,
  booleans, the current timestamp and date, and UUID generators. A default with no
  equivalent on the target (a sequence, a UUID function on SQLite, an arbitrary expression)
  is left off. The data copied is the same either way; this only affects rows inserted later
  that leave the column out. MySQL `datetime(p)` now maps to `timestamp(p)` on PostgreSQL.

## [1.1.0] - 2026-10-21

Post-migration data validation, Prometheus metrics, multi-schema PostgreSQL, and a set of fixes
for migrations that finished "successfully" while losing or mangling data.

### Behavior changes
Read these before upgrading from 1.0.0.
- **Validation runs by default.** A completed migration is now validated at L2 (row count +
  row fingerprint), and `xferdb migrate` waits for it and **exits non-zero when a table fails**.
  Scripts that wrap `xferdb migrate` can start failing where they used to pass. Turn it off per
  run with `--skip-validation` (`"validation": "off"`), or per project with
  `transfer.validation: off`. The old `validate` bool in transfer config was never read and is
  replaced by `validation` / `validation_level` / `validation_sample`.
- **A PostgreSQL source with no `Schema` migrates every non-system schema**, not just `public`.
  Tables in the connection's own schema keep bare names (so existing projects, checkpoints and
  plans are unaffected); tables in other schemas are named `schema.table` and land in the same
  schema on a PostgreSQL target. Set `Schema: public` to keep the 1.0.0 behaviour.
- **Engine table filter**: `loadtest.orders` now matches only that table; it used to also match
  a bare `orders`. `public.orders` still matches `orders`.
- **Async pipeline is on by default** in the web UI's run form.

### Added
- **Post-migration validation (#103)** — for every source, MongoDB included. The validator
  re-reads the source through the schema plan (so flattening, skipped fields and `_extra`
  reproduce themselves) and compares canonicalized values by the intended column type, so
  `true` vs `1`, `1.50` vs `1.5`, JSON key order and timestamp precision don't read as
  differences.
  - **L1** row counts; **L2** order-independent row fingerprint (also covers tables without a
    primary key); **L3** primary-key row diff that names missing, extra and changed rows (with
    the changed columns), for integer, text, decimal, uuid, date, Mongo `_id` and composite
    keys. `--sample N` limits L3 to a percentage. Up to 100 example rows per table are kept.
  - **Lossy by plan** — when a schema-plan override narrows a column (e.g. `numeric(10,4)` →
    `numeric(10,2)`, `double` → `integer` on MySQL, `timestamp` → `date`), the validator applies
    the same conversion the target does. A table whose only differences are those conversions is
    `expected_lossy`, not a failure.
  - **`per_table` mode** validates each table as soon as it finishes copying, while the rest
    are still running, so a bad table shows up early.
  - Live progress per table (step, rows read, rate, ETA) on the migration page and the tables
    page.
  - CLI: `xferdb validate [--level L1|L2|L3] [--sample N]`; `migrate --skip-validation`,
    `--validation after|per_table|off`, `--validation-level`, `--validation-sample`.
  - API: `POST/GET /migrations/:id/validations`, `GET/PATCH /validations/:id`,
    `GET /validations/:id/tables/:table/diffs`, `GET /projects/:id/validation-status`.
  - Web UI: validation controls on the run form and in project settings, per-table badges, a
    results card with *Validate now*, and a *View rows* drawer for L3 differences.
- **Prometheus metrics (#105)** — `xferdb server` serves `GET /metrics` (outside `/api/`, so the
  web process doesn't proxy it): rows/tables/migrations counters, batch read/write duration
  histograms, per-active-migration gauges (phase, progress, rows/s, ETA, tables by state), and
  Go runtime/process collectors.
- **PostgreSQL schemas** — a `Schema` setting on PostgreSQL connections (empty = all schemas on
  a source, one schema when set). Targets create the schema as needed (`CREATE SCHEMA IF NOT
  EXISTS`), COPY included. Preflight lists the schemas it found. Verified against YugabyteDB
  2025.2.5.2.
- **Database picker** — the connection editor asks for host, port, credentials and SSL mode
  first, then *Load databases* turns the Database field into a dropdown of the server's
  databases (`POST /api/v1/connections/databases`).
- **Create a missing target database** — when preflight fails only because the target database
  doesn't exist, the settings page (and the connection editor's target side) offers a
  *Create database* button. It is never automatic, so a mistyped name doesn't quietly become a
  new database.
- **Run form remembers its options per project** — workers, batch size, segment workers,
  performance options and validation choices are saved back to the project on *Run Migration*.
  Schema mode, bulk copy and table selection are deliberately not remembered.
- **Finished migrations list their tables** — `GET /api/v1/migrations/:id` returns per-table
  outcomes, and the migration page shows them instead of "No tables yet".

### Fixed
- **PostgreSQL OFFSET paging could skip and repeat rows** — with segment workers at 0 (the
  default) pages had no `ORDER BY`, so on large tables consecutive pages overlapped. A 2M-row
  copy wrote 2,000,000 rows holding only 1,242,222 distinct ids. Pages are now ordered by the
  primary key.
- **WriteBatch dropped fields missing from a batch's first record (#96)** — all three targets
  now take the column list from the table schema; absent fields are written as NULL.
- **MongoDB `_id` shapes that failed or were silently truncated (#97)** — a polymorphic `_id`
  (e.g. mostly Int64 with a few strings) now widens to `text` (or `bigint` for Int32/Int64)
  instead of taking the majority type; a compound (embedded-document) `_id` uses the `as_jsonb`
  strategy; a Binary `_id` overridden to `uuid` is written as canonical UUID text, and Binary
  values in any non-`bytea` column are written as UUID text or hex instead of invalid UTF-8.
  Keyset paging now stores the last `_id` as Extended JSON so it keeps its BSON type, and moves
  on to the next BSON type once one runs out. Previously every batch after the first used a
  string key for compound, Binary, and floating-point `_id`s. Because `$gt` only matches values
  of its own type, the migration stopped after the first 1000 rows with no error. Polymorphic
  `_id`s could drop every type after the first. Resume keys checkpointed by older versions
  still decode.
- **MongoDB nested flattening and long collection names (#98)** — flattening now recurses to
  every depth (grandchild columns were created but never written), and collection names longer
  than PostgreSQL's 63-byte identifier limit get a deterministic hashed suffix instead of two
  collections silently sharing one table.
- **MongoDB dotted field names (#117)** — a literal `"a.b"` key colliding with a nested
  `a: {b: …}` path is now reported as a warning in analyze and the CLI instead of merging
  silently.
- **MongoDB URIs the driver accepts but `url.Parse` doesn't** (e.g. a backslash in the
  password) no longer fail with "database name cannot be empty".
- **MySQL target passed source type names straight into DDL** — a PostgreSQL source failed
  `CREATE TABLE`. Types are now translated; unqualified `numeric` becomes `decimal(65,30)`
  (MySQL's bare `DECIMAL` drops every fraction digit) and timestamps become `datetime`
  (MySQL `TIMESTAMP` stops at 2038). TEXT/BLOB/JSON primary keys get a prefix length.
- **SQLite target type mapping and BLOB binding (#119)** — source types are mapped to SQLite
  affinities (wide numerics stay exact as TEXT), `[]byte` values are no longer stored as BLOB in
  non-BLOB columns (a MySQL → SQLite copy stored even `varchar` as BLOB), and composite primary
  keys are declared at table level.
- **SQLite "database is locked" failing tables under parallel writes (#124)** — the state store
  and the SQLite target each use a single write connection.
- **`sqlite://` DSNs from a config file** now open instead of failing with "unable to open
  database file".
- **PostgreSQL connection strings are quoted (#130)** — an empty password no longer swallows the
  next setting (which turned `sslmode=disable` into the password).
- **Schema-plan overrides from `project schema --set` blanked the column name and primary key
  (#113)** — overrides are now partial updates.
- **Engine lifecycle events could be dropped (#137)** and **table status write errors were
  ignored on segment-parallel paths (#138)**, leaving finished tables shown as in progress or
  not recorded as completed.
- **Stats snapshot shared its table slice with the collector (#125).**
- **Web UI**: loading tables no longer wipes values typed into the run form; static assets are
  sent with `Cache-Control: no-cache` so a browser picks up a new build after an upgrade.

### Changed
- Release binaries are no longer committed under `releases/`; they are attached to the Gitea
  release only.
- CI posts matrix results as PR comments rather than reviews (Gitea refuses self-approval).
- `github.com/prometheus/client_golang` v1.24.1 added (pinned: v1.25 requires Go 1.26).

## [1.0.0] - 2026-09-23

First stable release. Every adapter (PostgreSQL, MySQL, SQLite, MongoDB), the migration engine
(pause/resume/checkpointing), schema analysis, the REST API, CLI, and Web UI are complete. The
write path — default upsert and `--bulk-copy` — is implemented and has regression test coverage
for all three target adapters, and the full compatibility matrix (45 cases across every
supported source/target pairing, including dedicated bulk-copy cases) passes against real
infrastructure.

### Added
- **Bulk copy for MySQL and SQLite targets** — `--bulk-copy` previously only did something on postgres targets (COPY protocol); it's now implemented for mysql (`LOAD DATA LOCAL INFILE` via a registered `io.Reader`, using `REPLACE INTO TABLE` so a non-empty target degrades gracefully instead of erroring) and sqlite (multi-row `INSERT OR REPLACE` chunked under the bound-parameter limit, plus `PRAGMA synchronous = OFF` for the duration of the write). Still gated by the engine on `--truncate`/`--recreate-schema`. Web UI's "Bulk copy" option is no longer hidden for non-postgres targets.
- **Adapter test coverage** — `adapters/postgres`, `adapters/mysql`, and `adapters/sqlite` had zero unit tests; each now has a bulk-copy regression suite (postgres/mysql are opt-in via `XFERDB_TEST_TARGET_DSN` against a live database, sqlite runs unconditionally against a temp file) that would have caught the two adapter-specific bugs found while building this: postgres's COPY encoder bytea-mangling non-bytea `[]byte` values (e.g. a MySQL-sourced `DECIMAL` scanned as `[]byte`), and sqlite's `PRAGMA synchronous` rejecting changes inside an active transaction.
- **Web UI: tables-first project workflow** — clicking a project now lands directly on its
  table/collection list instead of a connection-settings page (moved to `#/projects/:id/settings`).
  That screen shows live migration status with Run/Pause/Resume/Cancel, and locks tables (with an
  explanatory banner) while a migration is active so schema edits can't race a running transfer.
- **Web UI: schema editor for every adapter pairing** — the split-view type-override editor
  (dropdown + Save with confirmation) previously only worked end-to-end for MongoDB→PostgreSQL;
  it's now generalized to Postgres/MySQL/SQLite pairings too. `OverridePlan` upserts instead of
  requiring a pre-seeded row, and the engine applies saved overrides to the target `CREATE TABLE`
  for relational sources (falling back off the postgres→postgres `pg_dump` fast path when
  overrides exist, since that path bypasses `CreateTable` entirely).
- **CI: xferdb-matrix compatibility gate** — `.gitea/workflows/xferdb-matrix-gate.yaml` triggers
  the Jenkins `xferdb-matrix` job (real Postgres/MySQL/MongoDB sources, `SIZE=SMOKE`) on every
  push/PR touching Go code, and posts an APPROVED or REQUEST_CHANGES review on the PR based on
  the result.
- **Structured config files (xferdb.yaml / xferdb.json)** — server settings, migration defaults, and named projects can now live in a single file under version control. Loaded from `--config`, `$XFERDB_CONFIG`, `./xferdb.{yaml,yml,json}`, or `~/.xferdb/config.{yaml,yml,json}` in that order. Precedence is CLI flag → env var → config file → built-in default.
- **`xferdb config` subcommand** — `init` writes a starter file, `show` prints the resolved config, `validate` checks syntax and semantics, `path` prints the resolved path.
- **DSN safety via `${VAR}` expansion** — DSN strings in config files can reference environment variables, so credentials never have to live in the file. `${VAR}` requires the var to be set; `${VAR:-default}` falls back. Missing required vars fail the load with a clear error pointing at the field.
- **Three example configs** in `examples/` (`xferdb.yaml`, `xferdb.json`, `xferdb.toml`) showing realistic project setups and the env-var DSN pattern.
- **Config-aware defaults** — `config.ResolveTransferConfig` lets `migrate`/`project create` honour file-defined defaults before consulting flags.
- **Tests** — `config/` covers YAML/JSON load, env expansion (set, default, missing), missing-file fallback, validation errors (duplicate names, unknown adapters, bad log level, negative values), and precedence (CLI > env > file > default).

### Notes
- **TOML is not yet supported** as of v1.0.0 (kept the dependency surface minimal). It returns a clear error explaining how to convert with `yq` / `toml2json`.

## [0.5.0] - 2026-09-09

### Added
- **Database info in preflight** — shows database type, version, host, database name, table count, size, and SSL status for both source and target
- **Support bundle** — `xferdb support-bundle [project]` generates a tar.gz diagnostic archive for troubleshooting (credentials automatically redacted)

### Fixed
- MySQL adapter no longer fails on URL-format DSNs (`mysql://user:pass@host:port/db`) — rebuilds them into the native `go-sql-driver/mysql` format instead of passing the URL straight to `sql.Open()`
- MySQL → PostgreSQL migrations now map MySQL types to their PostgreSQL equivalents (`datetime`→`timestamp`, `tinyint(1)`→`boolean`, `json`→`jsonb`, etc.) instead of failing with `pq: type "datetime" does not exist`
- Compatibility test matrix expanded to MongoDB 6.0/7.0/8.0/8.2/8.3 × PostgreSQL 14/15/16/17, MySQL 8.4 → PostgreSQL 17, and full PostgreSQL 14–17 cross-version migration — 27/27 passing

### Support Bundle Contents
- `system.json` — XferDB version, Go version, OS, architecture
- `project.json` — project configuration (passwords/DSN credentials redacted)
- `source_info.json` / `target_info.json` — database metadata
- `preflight.json` — permissions check results
- `migrations.json` — migration history with table progress
- `checkpoints.json` — resume checkpoints
- `source_schema.json` / `target_schema.json` — table schemas
- `schema_plan.json` — MongoDB schema plan (if applicable)

## [0.4.0] - 2024-09-06

### Added
- **MongoDB source adapter** with schema inference
- Schema analysis for MongoDB → PostgreSQL migrations (`xferdb project analyze`)
- Schema plan review and override (`xferdb project schema`)
- Percentage-based sampling for large MongoDB collections
- AI annotation interface for ambiguous field types
- Active project indicator in `project list`
- **Async pipeline mode** (`--async-pipeline`) — decouples reading and writing with buffered channels for higher throughput
- **Accurate MongoDB counts** (`--accurate-counts`) — use exact `CountDocuments` instead of estimates for accurate ETA
- **Stats history recording** — migration statistics recorded every 5 seconds; view with `--history` after completion
- **Stats history API** — `GET /api/v1/migrations/:id/stats/history` returns all recorded snapshots
- **Detailed table status** — shows "counting rows...", "waiting for schema", "waiting for indexes" during migration

### Fixed
- Row totals now correct when MongoDB over-estimates document counts
- ETA recalculated using corrected totals (not stale estimates)
- Rate decays when no batches arrive (e.g., during bulk copy setup) instead of staying frozen

## [0.3.0] - 2024

### Added
- **Native schema transfer** — postgres→postgres uses `pg_dump`/`psql` to preserve extensions, custom types, vector indexes
- **Bulk copy mode** (`--bulk-copy`) — PostgreSQL `COPY` protocol for high-throughput writes
- **Resource monitoring** — live display of goroutines, heap, CPU%, GC cycles
- **Structured server logging** — JSON log file with `--log-file`, configurable level with `--log-level`
- Post-schema progress display (shows each index/constraint as it builds)

## [0.2.0] - 2024

### Added
- PostgreSQL, MySQL, SQLite source and target adapters
- Parallel table migration (`--table-workers`)
- Intra-table parallel segments (`--segment-workers`)
- Preflight checks with actionable error hints
- Pause / resume / cancel lifecycle
- Checkpoint-based crash recovery
- Selective table migration (`--tables`)
- Multi-project support with named projects
