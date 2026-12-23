CREATE TABLE IF NOT EXISTS absolute_secure_messaging_directory_tenants (
 tenant_digest TEXT PRIMARY KEY
);
CREATE TABLE IF NOT EXISTS absolute_secure_messaging_directory (
 tenant_digest TEXT NOT NULL REFERENCES absolute_secure_messaging_directory_tenants(tenant_digest),
 entry_digest TEXT NOT NULL,
 value TEXT NOT NULL,
 PRIMARY KEY(tenant_digest, entry_digest)
);
