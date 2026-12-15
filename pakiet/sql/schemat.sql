CREATE TABLE odzd_customers (
    customer_id NUMBER(10, 0) PRIMARY KEY,
    customer_name VARCHAR2(100 CHAR) NOT NULL
);

CREATE TABLE odzd_products (
    product_id NUMBER(10, 0) PRIMARY KEY,
    product_name VARCHAR2(100 CHAR) NOT NULL
);

CREATE TABLE odzd_orders (
    order_id NUMBER(10, 0) PRIMARY KEY,
    customer_id NUMBER(10, 0) NOT NULL REFERENCES odzd_customers (customer_id),
    order_date DATE NOT NULL,
    status VARCHAR2(15 CHAR) NOT NULL CHECK (status IN ('NOWE', 'ZREALIZOWANE', 'ANULOWANE'))
);

CREATE TABLE odzd_order_items (
    order_item_id NUMBER(10, 0) PRIMARY KEY,
    order_id NUMBER(10, 0) NOT NULL REFERENCES odzd_orders (order_id),
    product_id NUMBER(10, 0) NOT NULL REFERENCES odzd_products (product_id),
    quantity NUMBER(3, 0) NOT NULL CHECK (quantity > 0),
    unit_price_grosze NUMBER(7, 0) NOT NULL CHECK (unit_price_grosze > 0)
);

CREATE INDEX odzd_items_order_ix ON odzd_order_items (order_id);
CREATE INDEX odzd_items_product_ix ON odzd_order_items (product_id);
CREATE INDEX odzd_orders_customer_ix ON odzd_orders (customer_id);
