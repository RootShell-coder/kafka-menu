# Access model migration 030

Migration 030 replaces legacy direct capability grants with AKHQ-style Role
Set bindings. It creates one role per legacy grant, so cluster/resource scopes
remain attached to the original permission and cannot form a broader
cross-product. Existing Role Set IDs and user assignments are not changed.

Before upgrading, stop writes to access administration and export the report:

```sh
psql "$DATABASE_URL" -f docs/sql/access-model-report-before-030.sql --csv -o access-before.csv
```

After the application migration completes, export the new representation:

```sh
psql "$DATABASE_URL" -f docs/sql/access-model-report-after-030.sql --csv -o access-after.csv
```

Review principal and Role Set row counts, then compare every legacy capability
with its canonical Resource/Action mapping from `docs/security/access-model.md`. An
unknown legacy capability aborts migration 030 before the legacy column is
dropped. Keep both reports with the deployment change record.

Migration 030 stores its pre-change group JSON in
`access_migration_030_backup_groups`. If validation fails, stop Kafka Menu and
run `docs/sql/access-model-rollback-030.sql`, then deploy the pre-030 binary.
The rollback removes only deterministic `migrated-*` roles created by 030,
restores both group JSON documents, and leaves user assignments untouched.
