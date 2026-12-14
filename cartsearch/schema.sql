CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE IF NOT EXISTS product (
    product_id bigint PRIMARY KEY,
    version bigint NOT NULL CHECK (version > 0),
    title text NOT NULL,
    category text NOT NULL,
    brand text NOT NULL,
    color text NOT NULL,
    price_usd numeric(12,2) NOT NULL CHECK (price_usd > 0),
    inventory integer NOT NULL CHECK (inventory >= 0),
    terms text[] NOT NULL,
    embedding vector(384) NOT NULL,
    ctr double precision NOT NULL DEFAULT .10 CHECK (ctr BETWEEN 0 AND 1),
    cvr double precision NOT NULL DEFAULT .05 CHECK (cvr BETWEEN 0 AND 1),
    popularity double precision NOT NULL DEFAULT 0 CHECK (popularity >= 0)
);
CREATE INDEX IF NOT EXISTS product_terms ON product USING gin(terms);
CREATE INDEX IF NOT EXISTS product_facet ON product(category,brand,color,price_usd);

CREATE TABLE IF NOT EXISTS query_product (
    query text NOT NULL,
    product_id bigint REFERENCES product,
    pair_ctr double precision NOT NULL CHECK (pair_ctr BETWEEN 0 AND 1),
    PRIMARY KEY(query,product_id)
);
CREATE TABLE IF NOT EXISTS publications (
    generation bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    published_at timestamptz DEFAULT now(),
    encoder text NOT NULL,
    manifest jsonb NOT NULL
);
CREATE TABLE IF NOT EXISTS requests (
    request_id uuid PRIMARY KEY, user_id text NOT NULL, query text NOT NULL,
    shown bigint[] NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
    clicked bigint, purchased boolean NOT NULL DEFAULT false
);
CREATE TABLE IF NOT EXISTS outbox (
    seq bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payload jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS rejected (
    topic text, partition_id int, message_offset bigint, reason text NOT NULL,
    PRIMARY KEY(topic, partition_id, message_offset)
);
