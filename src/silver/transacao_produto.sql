SELECT
    idTransacaoProduto,
    idTransacao,
    QtdeProduto AS nrQuantidadeProduto,
    IdProduto AS descNomeProduto
FROM bronze.transactions_product