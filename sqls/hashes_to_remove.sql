SELECT blake2b AS "blake2b!"
FROM objects
WHERE revision = ANY($1::int[])
  AND blake2b IS NOT NULL
EXCEPT
SELECT blake2b
FROM objects
WHERE revision = ANY($2::int[])
  AND blake2b IS NOT NULL;
