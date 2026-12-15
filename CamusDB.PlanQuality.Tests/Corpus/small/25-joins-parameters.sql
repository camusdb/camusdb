-- Joins whose filters have bound parameters. The planner estimates each filter from the value that
-- the statement binds, so a common value and a rare one can get different plans.

-- query: jp-3-status-common
-- tags: join, join:chain, tables:3, parameters
-- params: @status = 'delivered'
SELECT c.segment_id, SUM(i.quantity) AS q FROM orders o JOIN order_items i ON i.order_id = o.id JOIN customers c ON c.id = o.customer_id WHERE o.status = @status GROUP BY c.segment_id ORDER BY c.segment_id;

-- query: jp-3-status-rare
-- tags: join, join:chain, tables:3, parameters
-- params: @status = 'cancelled'
SELECT c.segment_id, SUM(i.quantity) AS q FROM orders o JOIN order_items i ON i.order_id = o.id JOIN customers c ON c.id = o.customer_id WHERE o.status = @status GROUP BY c.segment_id ORDER BY c.segment_id;

-- query: jp-3-method-common
-- tags: join, join:chain, tables:3, parameters
-- params: @method = 'card', @stars = 4
SELECT COUNT(*) AS n FROM payments p JOIN orders o ON o.id = p.order_id JOIN reviews r ON r.customer_id = o.customer_id WHERE p.method = @method AND r.stars < @stars;

-- query: jp-3-two-sides
-- tags: join, join:chain, tables:3, parameters, range
-- params: @day = 10, @price = 2000
SELECT COUNT(*) AS n FROM orders o JOIN order_items i ON i.order_id = o.id JOIN products p ON p.id = i.product_id WHERE o.day_id >= @day AND p.price < @price;

-- query: jp-4-in-list
-- tags: join, join:chain, tables:4, parameters, in-list
-- params: @s1 = 'delivered', @s2 = 'shipped', @country = 1
SELECT ci.id, COUNT(*) AS n FROM cities ci JOIN customers c ON c.city_id = ci.id JOIN orders o ON o.customer_id = c.id JOIN payments p ON p.order_id = o.id WHERE o.status IN (@s1, @s2) AND ci.country_id = @country GROUP BY ci.id ORDER BY ci.id;

-- query: jp-4-like
-- tags: join, join:chain, tables:4, parameters, like
-- params: @pattern = 'del%', @year = 2015
SELECT COUNT(*) AS n FROM customers c JOIN orders o ON o.customer_id = c.id JOIN order_items i ON i.order_id = o.id JOIN products p ON p.id = i.product_id WHERE o.status LIKE @pattern AND c.signup_year > @year;
