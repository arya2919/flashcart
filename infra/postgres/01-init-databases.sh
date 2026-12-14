#!/bin/sh
set -eu

psql -v ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" \
  --dbname postgres \
  -v catalog_user="$CATALOG_DB_USER" \
  -v catalog_password="$CATALOG_DB_PASSWORD" \
  -v inventory_user="$INVENTORY_DB_USER" \
  -v inventory_password="$INVENTORY_DB_PASSWORD" \
  -v order_user="$ORDER_DB_USER" \
  -v order_password="$ORDER_DB_PASSWORD" \
  -v payment_user="$PAYMENT_DB_USER" \
  -v payment_password="$PAYMENT_DB_PASSWORD" \
  -f /etc/flashcart/postgres/init.sql
