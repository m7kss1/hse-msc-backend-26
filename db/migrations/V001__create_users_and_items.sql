CREATE TABLE users (
    id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    first_name TEXT NOT NULL CHECK (first_name ~ '[^[:space:]]'),
    last_name TEXT NOT NULL CHECK (last_name ~ '[^[:space:]]'),
    is_verified BOOLEAN NOT NULL,
    violations_qty INTEGER NOT NULL CHECK (violations_qty >= 0)
);

CREATE TABLE items (
    id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    seller_id INTEGER NOT NULL REFERENCES users (id),
    name TEXT NOT NULL CHECK (name ~ '[^[:space:]]'),
    description TEXT NOT NULL CHECK (description ~ '[^[:space:]]'),
    category INTEGER NOT NULL CHECK (category > 0),
    images_qty INTEGER NOT NULL CHECK (images_qty >= 0)
);

CREATE INDEX items_seller_id_idx ON items (seller_id);
