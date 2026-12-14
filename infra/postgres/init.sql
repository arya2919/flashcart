-- FlashCart PostgreSQL 16 Initialization (executed once on empty volume)
-- Creates 4 isolated databases and 4 non-superuser roles with strict cross-DB isolation.
-- No business tables or schemas are created here; Flyway manages those per service.

-- 1. Create non-superuser roles
SELECT format(
    'CREATE ROLE %I WITH LOGIN PASSWORD %L NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT',
    :'catalog_user', :'catalog_password'
) \gexec

SELECT format(
    'CREATE ROLE %I WITH LOGIN PASSWORD %L NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT',
    :'inventory_user', :'inventory_password'
) \gexec

SELECT format(
    'CREATE ROLE %I WITH LOGIN PASSWORD %L NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT',
    :'order_user', :'order_password'
) \gexec

SELECT format(
    'CREATE ROLE %I WITH LOGIN PASSWORD %L NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT',
    :'payment_user', :'payment_password'
) \gexec

-- 2. Create 4 isolated databases owned by their respective roles
SELECT format('CREATE DATABASE catalog_db OWNER %I', :'catalog_user') \gexec
SELECT format('CREATE DATABASE inventory_db OWNER %I', :'inventory_user') \gexec
SELECT format('CREATE DATABASE order_db OWNER %I', :'order_user') \gexec
SELECT format('CREATE DATABASE payment_db OWNER %I', :'payment_user') \gexec

-- 3. Enforce strict cross-database isolation: revoke PUBLIC connect/all on all databases
REVOKE ALL ON DATABASE postgres FROM PUBLIC;
REVOKE ALL ON DATABASE catalog_db FROM PUBLIC;
REVOKE ALL ON DATABASE inventory_db FROM PUBLIC;
REVOKE ALL ON DATABASE order_db FROM PUBLIC;
REVOKE ALL ON DATABASE payment_db FROM PUBLIC;

-- 4. Grant CONNECT and ALL strictly to each database's owning role
SELECT format('GRANT ALL PRIVILEGES ON DATABASE catalog_db TO %I', :'catalog_user') \gexec
SELECT format('GRANT ALL PRIVILEGES ON DATABASE inventory_db TO %I', :'inventory_user') \gexec
SELECT format('GRANT ALL PRIVILEGES ON DATABASE order_db TO %I', :'order_user') \gexec
SELECT format('GRANT ALL PRIVILEGES ON DATABASE payment_db TO %I', :'payment_user') \gexec
