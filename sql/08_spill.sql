SELECT COUNT(*) AS groups, SUM(lines) AS sales_lines,
       SUM(net) AS net_sales
FROM (
    SELECT replica, order_id, line_number,
           COUNT(*) AS lines, SUM(net_sales) AS net
    FROM scaled_sales
    GROUP BY replica, order_id, line_number
) AS grouped_sales
