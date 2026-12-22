#!/bin/sh
set -eu
pg_restore -l /tmp/db.dump | grep -vE ' SCHEMA ([-] )?public | EXTENSION [-] plpgsql ' >/tmp/restore.list
pg_restore -L /tmp/restore.list -U hive --single-transaction --no-owner --no-acl -d metastore /tmp/db.dump
