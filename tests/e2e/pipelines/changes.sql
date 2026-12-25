INSERT INTO {{ sink('cosmos', 'orders_copy') }}
select id, region, n, name
from {{ source('cosmos', 'orders_feed') }}
