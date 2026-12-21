# Integration Tests

The integration tests run connector paths against a real PlanetScale/Vitess
database. They are gated behind Go's `integration` build tag, run in CI as a
dedicated job, and can also be run locally.

## Credentials

Keep credentials out of git. The tests accept either a JSON config file:

```json
{
  "host": "aws.connect.psdb.cloud",
  "database": "fivetran",
  "username": "user",
  "password": "password",
  "treat_tiny_int_as_boolean": true,
  "use_replica": false
}
```

or environment variables:

```sh
export DATABASE_HOST=aws.connect.psdb.cloud
export DATABASE_NAME=fivetran
export DATABASE_USERNAME=...
export DATABASE_PASSWORD=...
```

Optional environment overrides:

```sh
export DATABASE_TREAT_TINY_INT_AS_BOOLEAN=true
export DATABASE_USE_REPLICA=false
export DATABASE_SHARDED_NAME=fivetran_sharded
```

The tests create tables with plain `CREATE TABLE` and change the sharded
keyspace's VSchema with `ALTER VSCHEMA`, so they need a branch that allows
direct DDL: a development branch, or a branch with safe migrations off. On a
branch with safe migrations on they fail with `direct DDL is disabled`.

The database needs an unsharded keyspace and a sibling sharded keyspace named
`${DATABASE_NAME}_sharded`. It must have two shards so the suite can prove
that VStream reads and checkpoints both shards. For example:

```sh
pscale keyspace create <database> <branch> <database>_sharded \
  --cluster-size ps-10 \
  --shards 2 \
  --wait \
  --org <org>
```

The sharded tests create their own tables in that keyspace and add a temporary
`hash(id)` VSchema vindex for each table before writing rows.

### On a throwaway development branch

A development branch off a production branch gets the same keyspaces, so the
simplest local setup is a development branch of your own, deleted when you are
done (`keyspace show` should report two shards for `<database>_sharded`):

```sh
pscale branch create <database> fs-local-<you> --from main --wait --org <org>
pscale keyspace show <database> fs-local-<you> <database>_sharded --org <org>
pscale password create <database> fs-local-<you> fs-local-<you> \
  --role admin --ttl 2h --format json --org <org>
```

Use `access_host_url`, `username` and `plain_text` from the password as
`DATABASE_HOST`, `DATABASE_USERNAME` and `DATABASE_PASSWORD`, and the database
name as `DATABASE_NAME`. When you are done:

```sh
pscale branch delete <database> fs-local-<you> --force --org <org>
```

Don't name your own branch `fs-it-<number>-<number>`: that is the pattern of the
CI job's branches, and the job deletes those when they are more than three
hours old.

## Integration Tests in CI

The GitHub Actions `Integration Tests` job runs `make test-integration-stress`
on a development branch of its own. It uses no stored secrets:

1. `planetscale/auth-action` exchanges the job's GitHub OIDC token for a
   short-lived PlanetScale service token.
2. The job creates the development branch `fs-it-<run id>-<run attempt>` off
   the parent branch with `pscale branch create --wait`, and checks that
   `<database>_sharded` has two shards on it.
3. It creates an admin password on that branch with a one hour TTL and
   passes it to the tests as `DATABASE_*`.
4. A final step deletes the branch, also when the tests fail or the run is
   cancelled. A run that could not clean up leaves a branch behind; the next
   run deletes `fs-it-<run id>-<run attempt>` branches that are more than
   three hours old, and no other branch.

Each run has its own branch, so runs do not share tables. Pull requests from
forks skip the job, as they get no OIDC token for this repository.

The job reads these repository variables, shared with the `E2E` jobs:

| variable | content |
|---|---|
| `E2E_PS_ORG` | PlanetScale organization that owns the OIDC trust and the database |
| `E2E_PS_OIDC_TRUST` | ID of the OIDC trust for this repository |
| `E2E_PS_DATABASE` | database to branch from |
| `E2E_PS_BRANCH` | parent branch (default `main`) |
| `INTEGRATION_PS_DATABASE` | optional: a different database for the integration tests |
| `INTEGRATION_PS_BRANCH` | optional: a different parent branch for the integration tests |

The OIDC trust's service token additionally needs to create and delete
development branches (`create_branch`, `delete_branch`), read branches and
keyspaces (`read_branch`) and create passwords on development branches
(`connect_branch`), and its lifetime has to cover one job (up to an hour).

Without those variables set, the job fails in `planetscale/fivetran-source`,
so that it can't pass without running a test. In a fork, which has no OIDC
trust, it is skipped with a notice.

## Running

Using a config file:

```sh
PS_INTEGRATION_CONFIG=/absolute/path/to/integration.json make test-integration
```

Using environment variables:

```sh
make test-integration
```

To include the heavier burst-load scenario:

```sh
make test-integration-stress
```

Stress settings can be tuned with environment variables:

```sh
export INTEGRATION_STRESS_ROWS=1000
export INTEGRATION_STRESS_CYCLES=5
```

The tests create tables with the `fs_integration_` prefix and drop them during
test cleanup. Use an empty disposable database or branch. If a run is
interrupted, manually drop leftover `fs_integration_%` tables before the next
run, or delete the throwaway branch.

## Coverage

The default suite exercises:

- real MySQL DDL/DML setup
- schema discovery from `information_schema`
- real Connect/VStream reads through `lib.ConnectClient`
- production `Sync.Handle`
- production schema-aware record serialization
- checkpoint round-tripping between sync calls
- insert, update, delete, truncate, and `tinyint(1)` boolean serialization
- `BIT` values across widths
- enum and set schema values that include commas and escaped quotes
- scalar serialization for decimal, JSON, binary, date, datetime, timestamp, and null values
- idle syncs that should emit no records once the cursor is current
- repeated mutation bursts across several checkpointed syncs
- sibling keyspace shard discovery where one keyspace name is a prefix of another
- sharded-keyspace syncs with temporary VSchema entries, rows on both shards, and checkpoint state for every shard
- mid-table DDL and an `ADD COLUMN` behind the saved cursor, both raising a re-sync Task

The stress suite repeats the burst pattern with configurable row counts and
cycles. Add future scenarios as additional `TestIntegration...` tests in the
same build-tagged package.

## End-to-end schema change matrix

`make test-e2e` runs `TestE2ESchemaChanges`: for every kind of schema change it
syncs a table together with a bystander table, writes rows, applies the change
as Vitess Online DDL, writes more rows and resumes from the saved state. Each
case then has to end as expected: the table synced with every value under the
right column name, or the expected re-sync Task was raised and the table's
cursor did not move. The bystander table has to sync in every case.

It uses the same credentials as the integration tests and only runs with
`E2E=1` (set by the make target):

```sh
export E2E_KEYSPACE=fivetran_sharded   # default: DATABASE_NAME
export E2E_TRACKER=on                  # the keyspace has track_schema_versions on; default: off
export E2E_CASES=add_end,reorder       # default: all cases
make test-e2e
```

Schema changes are applied in one of two ways:

- **Direct Online DDL** (default): each `ALTER` runs on the connection with
  `ddl_strategy = 'vitess'`. The branch must have safe migrations off. Only
  this way runs the `rename_readd` case (a column renamed and its old name
  added again in one `ALTER`), which a deploy request can't express.
- **Deploy requests**: with `E2E_PS_ORG`, `E2E_PS_DATABASE` and `E2E_PS_BRANCH`
  set, every schema change goes through a deploy request from a short-lived dev
  branch into that branch, using the `pscale` CLI (and `mysql`, for
  `pscale shell`). `pscale` uses its login, or a service token from
  `PLANETSCALE_SERVICE_TOKEN_ID` and `PLANETSCALE_SERVICE_TOKEN`. Use this for
  branches with safe migrations on. A full run takes about an hour per keyspace.
  Without `DATABASE_*` or `PS_INTEGRATION_CONFIG`, the test creates a branch
  password with `pscale` for the run (4 hour TTL) and deletes it afterwards, so
  being logged in to `pscale` is all a local run needs:

  ```sh
  export E2E_PS_ORG=my-org E2E_PS_DATABASE=fivetran E2E_PS_BRANCH=main
  make test-e2e
  ```

The tables have the `fs_e2e_` prefix and are dropped when the test ends, except
`fs_e2e_placeholder`: with deploy requests it stays, because a deploy request
that would leave the database without any table is rejected. If a
run is interrupted, drop leftover `fs_e2e_%` tables (and, in a sharded
keyspace, their VSchema entries and the `fs_e2e_hash` vindex) and delete
leftover `fs-e2e-` dev branches.

### In CI

The `E2E` jobs in `.github/workflows/ci.yml` run the matrix against three
keyspaces of one database, one at a time, because deploy requests queue per
database:

| keyspace | runs |
|---|---|
| `<database>_tracked` (sharded, `track_schema_versions` on) | pushes to `main`, pull requests with the `e2e` label, and when the workflow is started by hand |
| `<database>` (unsharded) and `<database>_sharded`, both with the tracker off | only on request: pull requests with the `e2e-tracker-off` label, or the checkbox when starting the workflow by hand |

The tracked keyspace is the one where the connector carries on after a schema
change. With the tracker off it asks for the tracker and a re-sync, which
changes less often and takes two more hours to run.

The jobs use no stored secrets. `planetscale/auth-action` exchanges the job's
GitHub OIDC token for a short-lived PlanetScale service token, and the test
creates its own branch password with it. They are skipped until these
repository variables are set:

| variable | content |
|---|---|
| `E2E_PS_ORG` | PlanetScale organization that owns the OIDC trust and the database |
| `E2E_PS_OIDC_TRUST` | ID of the OIDC trust for this repository |
| `E2E_PS_DATABASE` | database name |
| `E2E_PS_BRANCH` | production branch with safe migrations on (default `main`) |

The OIDC trust's service token needs to: read the database and its branches,
create and delete branches, connect to a branch (`pscale shell`), create and
delete branch passwords on the production branch, read and update a keyspace's
VSchema, and create, deploy and read deploy requests. Its lifetime has to cover
one job (up to two hours).
