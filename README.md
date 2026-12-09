# cosmic_lakehouse
Engenharia de dados aplicada ao universo, Databricks lakehouse.

## Databricks Asset Bundle

Este repositório contém o bundle Databricks `cosmic_lakehouse`, com a workflow:

1. Ingestão Bronze (CAD e NeoWs)
2. Normalização Silver (CAD e NeoWs)
3. Construção das tabelas Gold

### Pré-requisitos

- Databricks CLI configurada
- Variáveis de ambiente `DATABRICKS_HOST` e `DATABRICKS_TOKEN`
- Permissões para criar ou atualizar notebooks e jobs no workspace
- Permissão para criar o catálogo `nasa_si` e seus schemas/volumes
- Secret opcional `nasa_si/neows_api_key` no scope `nasa_si`

### Validar

```powershell
databricks bundle validate
```

### Desenvolvimento

```powershell
databricks bundle deploy --target dev
databricks bundle run cosmic_lakehouse_pipeline --target dev
```

### Produção

```powershell
databricks bundle deploy --target prod
databricks bundle run cosmic_lakehouse_pipeline --target prod
```

O ano da ingestão pode ser alterado em `databricks.yml` pela variável `year`, ou durante o deploy:

```powershell
databricks bundle deploy --target dev --var year=2026
```
