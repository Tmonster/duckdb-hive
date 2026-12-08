SELECT count(*), sum(t.value)
FROM t
JOIN (SELECT strftime(DATE '2003-01-01' + (365 * i)::INTEGER, '%Y-%m-%d') AS dt FROM range(10) r(i)) days USING (dt);
