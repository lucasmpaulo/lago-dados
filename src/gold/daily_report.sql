SELECT
    DATE(T1.dtTransacao) AS dtRef,
    T3.NomeProduto,
    count(DISTINCT T1.IdTransacao) AS nrQuantidadeTransacoes,
    count(DISTINCT T1.IdCliente) AS nrQuantidadeCliente,
    sum(T1.nrPontosTransacao) as nrQuantidadePontos,
    sum(CASE WHEN T1.nrPontosTransacao > 0 then nrPontosTransacao ELSE 0 END) as nrQuantidadePontosPos,
    sum(CASE WHEN T1.nrPontosTransacao < 0 then nrPontosTransacao ELSE 0 END) as nrQuantidadePontosNeg
FROM silver.transacao AS T1
LEFT JOIN silver.transacao_produto AS T2
    ON T1.IdTransacao = T2.idTransacao
LEFT JOIN silver.produtos AS T3
    ON try_cast(T2.descNomeProduto AS INT) = T3.IdProduto
WHERE 
    DATE(T1.dtTransacao) = '{dt_ref}'
    AND T3.NomeProduto IS NOT NULL
GROUP BY dtRef, T3.NomeProduto GROUPING SETS((dtRef, T3.NomeProduto), (dtRef))
ORDER BY dtRef