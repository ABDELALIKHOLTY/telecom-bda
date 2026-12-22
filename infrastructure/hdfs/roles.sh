#!/bin/bash
set -e
groupadd -f data_engineer
groupadd -f data_scientist
groupadd -f data_analyst

id -u eng_user >/dev/null 2>&1 || useradd -M -g data_engineer eng_user
id -u sci_user >/dev/null 2>&1 || useradd -M -g data_scientist sci_user
id -u ana_user >/dev/null 2>&1 || useradd -M -g data_analyst ana_user

hdfs dfsadmin -refreshUserToGroupsMappings
