# Sistema de marcação de refeições — Serviços Distribuídos 2026/2027

Implementação em Java 17, Maven e gRPC.

## Arquitetura

Quatro processos independentes: Registo, Ementas, Contas e Marcações. Cada serviço mantém o seu estado em memória; os restantes serviços são descobertos através do Registo.

## Cantinas, ementas e pratos

O serviço Ementas guarda cada opção de prato como uma entrada independente, identificada por cantina, dia, tipo de refeição e `prato_id`. Uma cantina pode disponibilizar vários pratos para o mesmo almoço ou jantar, cada um com preço próprio.

- `cantinas`: lista as cantinas que já têm ementas registadas.
- `ementas <cantina> <AAAA-MM-DD>`: consulta os pratos e preços dessa cantina nesse dia.
- Ao definir capacidade, marcar ou subscrever, o cliente indica o `prato_id` escolhido.

As capacidades, ocupações e filas FIFO são independentes por prato. O preço debitado é obtido pelo serviço Ementas. O comando `listar` sem `prato_id` apresenta um resumo de todos os pratos da refeição, incluindo capacidade, ocupação e marcações confirmadas; pode receber `prato_id` opcional para consultar apenas um prato.

## Comandos do Cliente

Main class: `uminho.sd.Cliente`. Os argumentos não incluem o endereço do Registo.

| Operação | Argumentos |
|---|---|
| Listar serviços | `servicos` |
| Listar cantinas | `cantinas` |
| Criar conta | `criar-conta ana 2000` |
| Adicionar prato | `ementa Gualtar 2027-01-05 almoco p1 "Frango assado com arroz" 450 2` |
| Adicionar segundo prato | `ementa Gualtar 2027-01-05 almoco p2 "Lasanha vegetariana" 500 3` |
| Consultar ementa | `ementas Gualtar 2027-01-05` |
| Definir capacidade | `capacidade Gualtar 2027-01-05 almoco p1 2` |
| Marcar prato escolhido | `marcar pedido-001 ana Gualtar 2027-01-05 almoco p1` |
| Listar marcações de todos os pratos | `listar Gualtar 2027-01-05 almoco` |\n| Listar marcações de um prato | `listar Gualtar 2027-01-05 almoco p1` |
| Subscrever prato esgotado | `subscrever pedido-002 bruno Gualtar 2027-01-05 almoco p1 60` |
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
