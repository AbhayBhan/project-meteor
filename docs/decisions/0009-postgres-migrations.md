# 0009. Separate PostgreSQL migrations from catalog queries

Schema initialization belongs to the database, while queries that publish pipelines, lease delivery jobs, or update windows are easiest to review beside the domain logic that determines their transaction boundaries. The API still owns initialization and creates the starter catalog inside the startup transaction.

The `internal/postgres/migrations` directory holds the embedded SQL. The runner checks the filename sequence before applying each pending version. Files `001` through `005`, the `meteor_migrations` table, and the advisory lock identity carry forward from the original runner, so existing databases keep their applied versions. Keeping the SQL under `internal/` also puts it in the existing engine image build context. [Schema guide](../database.md)
