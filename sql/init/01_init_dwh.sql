-- Jalan otomatis sekali saat volume Postgres pertama kali dibuat
CREATE USER dwh WITH PASSWORD 'dwh';
CREATE DATABASE dwh OWNER dwh;

\connect dwh

CREATE SCHEMA IF NOT EXISTS bronze AUTHORIZATION dwh;
CREATE SCHEMA IF NOT EXISTS silver AUTHORIZATION dwh;
CREATE SCHEMA IF NOT EXISTS gold   AUTHORIZATION dwh;
