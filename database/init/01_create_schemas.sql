CREATE DATABASE IF NOT EXISTS ecommerce;
CREATE DATABASE IF NOT EXISTS ecommerce_audit;
CREATE DATABASE IF NOT EXISTS ecommerce_staging;
CREATE DATABASE IF NOT EXISTS ecommerce_analytics;

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS marts;

GRANT ALL PRIVILEGES ON ecommerce_audit.* TO 'ecommerce_user'@'%';
GRANT ALL PRIVILEGES ON raw.* TO 'ecommerce_user'@'%';
GRANT ALL PRIVILEGES ON staging.* TO 'ecommerce_user'@'%';
GRANT ALL PRIVILEGES ON marts.* TO 'ecommerce_user'@'%';

GRANT ALL PRIVILEGES ON ecommerce_staging.* TO 'ecommerce_user'@'%';
GRANT ALL PRIVILEGES ON ecommerce_analytics.* TO 'ecommerce_user'@'%';
FLUSH PRIVILEGES;