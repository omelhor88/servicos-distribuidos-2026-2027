# Serviços Distribuídos 2026/2027

## Comandos do Cliente

Main class: `uminho.sd.Cliente`. Os argumentos não incluem o endereço do Registo.

| Operação | Argumentos |
|---|---|
| Listar serviços | `servicos` |
| Listar cantinas | `cantinas` |
| Criar conta | `criar-conta ana 2000` |
| Adicionar prato | `ementa Azurem 2027-01-05 almoco p1 "Frango assado com arroz" 450 2` |
| Adicionar segundo prato | `ementa Azurem 2027-01-05 almoco p2 "Lasanha vegetariana" 500 3` |
| Consultar ementa | `ementas Azurem 2027-01-05` |
| Definir capacidade | `capacidade Azurem 2027-01-05 almoco p1 2` |
| Marcar prato escolhido | `marcar pedido-001 ana Azurem 2027-01-05 almoco p1` |
| Listar marcações de todos os pratos | `listar Azurem 2027-01-05 almoco` |\n| Listar marcações de um prato | `listar Azurem 2027-01-05 almoco p1` |
| Subscrever prato esgotado | `subscrever pedido-002 ana Azurem 2027-01-05 almoco p1 60` |
| Consultar saldo | `saldo ana` |
| Cancelar marcação | `cancelar pedido-001` |

O comando `ementa` recebe cantina, data, tipo, identificador do prato, nome do prato, preço em cêntimos e capacidade. Ao criar a opção no serviço Ementas, o Cliente configura também a capacidade correspondente no serviço Marcações. Coloca o nome do prato entre aspas quando contém espaços. O comando `capacidade` continua disponível para alterar a lotação posteriormente.

## Testes de carga

Main class `uminho.sd.Carga`:
```
CantinaTeste 2027-01-05 almoco 10 50 2000 450
```

Main class `uminho.sd.CargaSubscricoes`:
```
CantinaTeste 2027-01-05 almoco 5 2000 450
```

Os geradores usam o prato de teste `p1`.

## Arranque

Executar quatro configurações Application, pela ordem: `uminho.sd.RegistoServer`, `uminho.sd.EmentasServer`, `uminho.sd.ContasServer` e `uminho.sd.MarcacoesServer`. Manter os processos ativos.

## Invariantes e limitações

A reserva do lugar antecede o débito; o saldo não pode ficar negativo; operações monetárias e pedidos são idempotentes; cancelamentos só libertam o lugar após confirmação do reembolso. As filas de espera são FIFO e não bloqueiam uma thread do servidor por subscritor.

O estado é mantido em memória. A terminação abrupta de um serviço pode perder o respetivo estado. A funcionalidade 3.2 de tolerância a falhas de componentes não está implementada; a funcionalidade avançada selecionada é a 3.1.
