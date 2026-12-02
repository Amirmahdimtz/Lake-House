-- Local demo data. Applied automatically only when PostgreSQL volume is first created.
CREATE TABLE IF NOT EXISTS public.orders (
    order_id BIGINT PRIMARY KEY,
    customer_id BIGINT NOT NULL,
    city TEXT NOT NULL,
    amount NUMERIC(12,2) NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('paid', 'pending', 'cancelled')),
    order_date DATE NOT NULL
);

INSERT INTO public.orders (order_id, customer_id, city, amount, status, order_date)
VALUES
    (101, 1, 'Tehran', 120.00, 'paid', CURRENT_DATE - 1),
    (102, 2, 'Tabriz', 80.50, 'paid', CURRENT_DATE - 1),
    (103, 3, 'Tehran', 40.00, 'cancelled', CURRENT_DATE),
    (104, 4, 'Tehran', 300.00, 'pending', CURRENT_DATE),
    (105, 5, 'Tabriz', 110.00, 'paid', CURRENT_DATE),
    (106, 6, 'Isfahan', 420.00, 'paid', CURRENT_DATE)
ON CONFLICT (order_id) DO NOTHING;
