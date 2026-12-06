#!/bin/sh
set -eu
for host in mssql mssql-replica; do
  result=$(/opt/mssql-tools18/bin/sqlcmd -S "$host" -U sa -P "$MSSQL_SA_PASSWORD" -C -b -h -1 -W -Q "SET NOCOUNT ON; SELECT CASE WHEN DB_ID('LibrarySystem') IS NULL THEN 0 ELSE 1 END" | tr -d ' \r\n')
  if [ "$result" = 0 ]; then
    /opt/mssql-tools18/bin/sqlcmd -S "$host" -U sa -P "$MSSQL_SA_PASSWORD" -C -b -i /scripts/db.sql
  elif [ "$result" = 1 ]; then
    /opt/mssql-tools18/bin/sqlcmd -S "$host" -U sa -P "$MSSQL_SA_PASSWORD" -C -b -d LibrarySystem -Q "IF (SELECT COUNT(*) FROM sys.tables WHERE name IN ('Authors','Books','Readers','Copies','Loans','Fines')) <> 6 THROW 50000, 'Incomplete LibrarySystem schema', 1"
  else
    echo "Unexpected database check result on $host" >&2
    exit 1
  fi
done
