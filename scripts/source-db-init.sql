-- Create database
CREATE DATABASE source_db;

-- Connect to source_db
\c source_db;

-- Create products table
CREATE TABLE public.products (
    id SERIAL PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    price_cents INTEGER NOT NULL,
    created_at TIMESTAMPTZ DEFAULT NOW()
);

-- Insert sample data
INSERT INTO public.products (name, price_cents, created_at) VALUES 
('Laptop', 99999, NOW()),
('Mouse', 2500, NOW()),
('Keyboard', 7500, NOW());

-- Grant permissions for replication
ALTER TABLE public.products REPLICA IDENTITY FULL;
