-- Pergunta 1: média de total_amount por mês, yellow táxis
-- (média por corrida; a receita total do mês é exibida para contexto)
SELECT
    ref_month                       AS mes,
    COUNT(*)                        AS corridas,
    ROUND(AVG(total_amount), 2)     AS media_total_amount,
    ROUND(SUM(total_amount), 2)     AS receita_total
FROM consumption.trips
WHERE taxi_type = 'yellow'
GROUP BY ref_month
ORDER BY ref_month;

-- Pergunta 1 (média geral Jan-Mai)
SELECT ROUND(AVG(total_amount), 2) AS media_total_amount_jan_mai
FROM consumption.trips
WHERE taxi_type = 'yellow';

-- Pergunta 2: média de passageiros por hora do dia em maio, toda a frota
-- (passenger_count nulo é ignorado pelo AVG)
SELECT
    HOUR(tpep_pickup_datetime)          AS hora,
    COUNT(passenger_count)              AS corridas_com_passageiros_informados,
    ROUND(AVG(passenger_count), 3)      AS media_passageiros
FROM consumption.trips
WHERE ref_month = '2023-05'
GROUP BY HOUR(tpep_pickup_datetime)
ORDER BY hora;
