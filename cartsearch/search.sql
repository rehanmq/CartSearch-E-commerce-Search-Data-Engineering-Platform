-- Exact BM25 (k1=1.2, b=.75). df and length statistics use the full corpus.
WITH corpus AS (
    SELECT count(*)::float8 AS n, avg(cardinality(terms))::float8 AS av
    FROM product
), matches AS (
    SELECT p.product_id, cardinality(p.terms) AS dl,
        cardinality(array_positions(p.terms, q.term)) AS tf,
        count(*) OVER (PARTITION BY q.term)::float8 AS df
    FROM product p
    CROSS JOIN unnest(%(terms)s::text[]) AS q(term)
    WHERE p.terms && %(terms)s::text[] AND q.term = ANY(p.terms)
), lexical AS MATERIALIZED (
    SELECT product_id, sum(ln(1+(n-df+.5)/(df+.5))*tf*2.2/
                                  (tf+1.2*(.25+.75*dl/av)))::float8 AS bm25
    FROM matches CROSS JOIN corpus GROUP BY product_id
), eligible AS MATERIALIZED (
    SELECT product_id, (1-(embedding <=> %(vector)s::vector)) AS similarity
    FROM product
    WHERE (%(category)s::text IS NULL OR category=%(category)s)
      AND (%(brand)s::text IS NULL OR brand=%(brand)s)
      AND (%(color)s::text IS NULL OR color=%(color)s)
      AND (%(budget)s::numeric IS NULL OR price_usd<=%(budget)s)
      AND (NOT %(stock)s OR inventory>0)
), candidates AS (
    (SELECT e.product_id FROM eligible e JOIN lexical l USING(product_id)
     ORDER BY l.bm25 DESC, e.product_id LIMIT 100)
    UNION
    (SELECT product_id FROM eligible WHERE similarity >= %(threshold)s
     ORDER BY similarity DESC, product_id LIMIT 100)
)
SELECT p.product_id,p.title,p.category,p.brand,p.color,p.price_usd,p.inventory,
       p.ctr,p.cvr,p.popularity,coalesce(l.bm25,0) AS bm25,
       CASE WHEN e.similarity >= %(threshold)s THEN e.similarity ELSE 0 END AS cosine,
       coalesce(qp.pair_ctr, .1)::float8 AS pair_ctr
FROM candidates c JOIN product p USING(product_id)
JOIN eligible e USING(product_id)
LEFT JOIN lexical l USING(product_id)
LEFT JOIN query_product qp ON qp.product_id=p.product_id AND qp.query=%(query)s
