# Database migrations

No production migration is required for the initial Python reader.
The Python worker uses the existing additive-compatible `devices`, `readings`,
and `raw_files` tables. Any future constraint or index change must be tested
against an isolated database before production and must be backward-compatible.
