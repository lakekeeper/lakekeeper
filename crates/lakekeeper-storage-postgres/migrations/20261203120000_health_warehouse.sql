-- The foreign key to warehouse needs this lock. Gives up after 5 s, so a long-held lock does not
-- queue warehouse changes behind the migration; the next run retries.
SET LOCAL lock_timeout = '5s';
LOCK TABLE warehouse IN SHARE ROW EXCLUSIVE MODE;
SET LOCAL lock_timeout TO DEFAULT;

-- `queued_version` is the measurement version for which the tables of a warehouse were last queued
-- for measurement. A server that starts with a newer version enumerates the warehouses whose row is
-- missing or older.
create table health_warehouse (
    warehouse_id   uuid primary key references warehouse (warehouse_id) on delete cascade,
    queued_version int not null,
    queued_at      timestamptz not null
);
