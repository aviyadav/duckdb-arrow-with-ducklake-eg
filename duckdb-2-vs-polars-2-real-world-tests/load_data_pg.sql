DO $import$
BEGIN
  CREATE TABLE public.sales_data_100m (
    order_id bigint, order_date date, customer_id bigint,
    customer_name text, product_id bigint, product_names text,
    categories text, quantity integer, price numeric, total numeric
  );
  COPY public.sales_data_100m FROM 'data/sales_data_100m.csv'
    WITH (FORMAT csv, HEADER MATCH, ENCODING 'UTF8');
END
$import$;
