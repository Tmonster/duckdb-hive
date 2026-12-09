SELECT count(*), sum(t_date.value)
FROM t_date
JOIN (SELECT DATE '2003-01-01' + (365 * i)::INTEGER AS dt FROM range(10) r(i)) days USING (dt);
