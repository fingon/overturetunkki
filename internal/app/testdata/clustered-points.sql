COPY (
    SELECT md5(i::VARCHAR) AS id,
        ST_Point(x, y) AS geometry,
        {'primary': md5((i * 7)::VARCHAR) || md5((i * 3)::VARCHAR)} AS names,
        {'xmin': x, 'xmax': x, 'ymin': y, 'ymax': y} AS bbox
    FROM (
        SELECT i,
            10.0 + (i // 2048) * 0.05 + (i % 2048) * 0.00002 AS x,
            50.0 + ((i * 37) % 2048) * 0.0002 AS y
        FROM range(40960) AS source(i)
    )
    ORDER BY i
) TO '{{path}}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 2048)
