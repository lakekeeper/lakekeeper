-- The measurement version whose results the tables of a warehouse were enumerated for. A server
-- that starts with a newer version enumerates the warehouses whose row is missing or older.
create table health_warehouse (
    warehouse_id       uuid primary key references warehouse (warehouse_id) on delete cascade,
    enumerated_version int not null,
    enumerated_at      timestamptz not null
);
