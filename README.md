# ERP Loja - Backend Profissional

Este projeto agora roda com um backend ERP em Node.js + Express com persistencia em JSON, auditoria e APIs modulares.

## Modulos ERP incluidos

- Pedidos (compatibilidade com o front atual)
- Clientes (cadastro e busca)
- Produtos (cadastro e controle de estoque)
- Financeiro (lancamentos, dashboard e DRE)
- Auditoria (rastro de alteracoes)
- Administracao (export/import da base)

## Requisitos

- Node.js 18+

## Rodar local

```bash
npm install
npm start
```

Aplicacao em: `http://localhost:3000`

## Seguranca para ambiente de empresa

Defina token para bloquear escrita da API:

```bash
set ERP_API_TOKEN=seu_token_forte
npm start
```

Quando ativo, operacoes de escrita exigem header:

`x-api-token: seu_token_forte`

## Estrutura de dados

A base fica em:

- `data/erp-db.json`

Inclui:

- `pedidos`
- `clientes`
- `produtos`
- `financeiroLancamentos`
- `estoqueMovimentos`
- `auditLogs`
- `configuracoes`

## Endpoints principais

### Saude

- `GET /api/health`

### Pedidos (legado + compatibilidade)

- `GET /api/pedidos`
- `POST /api/pedidos`
- `PUT /api/pedidos/:id`
- `DELETE /api/pedidos/:id`

### Clientes

- `GET /api/erp/clientes?q=&page=&limit=`
- `POST /api/erp/clientes`
- `PUT /api/erp/clientes/:id`
- `DELETE /api/erp/clientes/:id`

### Produtos e estoque

- `GET /api/erp/produtos?q=&status=`
- `POST /api/erp/produtos`
- `PUT /api/erp/produtos/:id`
- `PATCH /api/erp/produtos/:id/estoque`

### Financeiro

- `GET /api/erp/financeiro/lancamentos?tipo=&status=`
- `POST /api/erp/financeiro/lancamentos`
- `PUT /api/erp/financeiro/lancamentos/:id`
- `DELETE /api/erp/financeiro/lancamentos/:id`
- `GET /api/erp/financeiro/dre?year=2026`

### Gestao executiva

- `GET /api/erp/dashboard?year=2026&month=3`
- `GET /api/erp/auditoria?limit=100`

### Administracao

- `GET /api/erp/admin/export`
- `POST /api/erp/admin/import`

## Backup e continuidade

- Execute export periodico via `GET /api/erp/admin/export`.
- Armazene backup fora do servidor (cloud + retencao).
- Em producao, rode com monitoramento de logs e rotacao de backup diaria.

## Observacao sobre frontend

O backend detecta automaticamente o HTML principal entre:

- `financeiro-rafaela (1) (1).html`
- `financeiro-rafaela (1).html`

Isso evita quebra por nome de arquivo.
