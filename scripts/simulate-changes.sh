#!/usr/bin/env bash
# Make random inserts, updates and deletes in Postgres so there is something to capture.
# Usage: bash scripts/simulate-changes.sh [number_of_changes]   (default 20)
set -euo pipefail

count="${1:-20}"

run_sql() {
  docker compose exec -T postgres psql -q -U postgres -d shop -c "$1" > /dev/null
}

cities="ARRAY['Ahmedabad','Pune','Mumbai','Delhi','Bengaluru','Surat']"
statuses="ARRAY['NEW','PAID','SHIPPED','DELIVERED','CANCELLED']"

for i in $(seq 1 "$count"); do
  case $(( RANDOM % 6 )) in
    0) op="insert customer"
       run_sql "INSERT INTO customers (first_name, last_name, email, city)
                VALUES ('User', 'No' || $i, 'user' || floor(random()*1e9)::bigint || '@example.com',
                        ($cities)[1 + floor(random()*6)::int]);" ;;
    1) op="update customer"
       run_sql "UPDATE customers SET city = ($cities)[1 + floor(random()*6)::int], updated_at = now()
                WHERE id = (SELECT id FROM customers ORDER BY random() LIMIT 1);" ;;
    2) op="insert order"
       run_sql "INSERT INTO orders (customer_id, amount)
                SELECT id, round((random()*5000)::numeric, 2) FROM customers ORDER BY random() LIMIT 1;" ;;
    3|4) op="update order"
       run_sql "UPDATE orders SET status = ($statuses)[1 + floor(random()*5)::int], updated_at = now()
                WHERE id = (SELECT id FROM orders ORDER BY random() LIMIT 1);" ;;
    5) op="delete customer (cascades to orders)"
       run_sql "DELETE FROM customers WHERE id = (SELECT id FROM customers ORDER BY random() LIMIT 1);" ;;
  esac
  echo "[$i/$count] $op"
  sleep 1
done
