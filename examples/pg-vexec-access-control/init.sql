CREATE EXTENSION vexec;
CREATE EXTENSION vexec_parquet;

CREATE ROLE peter LOGIN PASSWORD 'peter-demo';
CREATE ROLE anna LOGIN PASSWORD 'anna-demo';

CREATE TABLE customers (id integer PRIMARY KEY, country text NOT NULL);
INSERT INTO customers VALUES (1, 'DE'), (2, 'GB'), (3, 'DE');
GRANT SELECT ON customers TO peter, anna;

-- Import requires server file privileges. Peter can bind only this table.
-- The catalog client selects the token of the session login.
CREATE FUNCTION public.import_sales() RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog AS $$
BEGIN
    PERFORM vexec_parquet.import_iceberg('sales.transactions', 'public', 'transactions');
    GRANT SELECT ON public.transactions TO peter, anna;
END;
$$;
REVOKE ALL ON FUNCTION public.import_sales() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION public.import_sales() TO peter;
