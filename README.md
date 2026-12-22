# Sistema de marcação de refeições — Serviços Distribuídos 2026/2027

Implementação em **Java 17 + Maven + gRPC**, seguindo as versões e a organização dos exemplos `grpc-guiao5` e `grpc-falhas-g7` disponibilizados nas aulas.

## Arquitetura

Quatro processos independentes:

| Processo | Porto por omissão | Estado |
|---|---:|---|
| `RegistoServer` | 50051 | Nome lógico → endereço gRPC |
| `EmentasServer` | 50052 | Refeições, cantinas, dias e preços |
| `ContasServer` | 50053 | Saldos e operações monetárias |
| `MarcacoesServer` | 50054 | Capacidades, lugares ocupados, marcações e lista de espera |

Cada serviço mantém o seu estado na sua própria memória. Não existem mapas, ficheiros ou bases de dados partilhados. A descoberta é feita pelo serviço de registo; o único endereço conhecido por omissão pelos processos é o do registo (`localhost:50051`). O endereço e o porto de cada processo podem ser alterados nos argumentos de arranque.

Os contratos gRPC estão em `src/main/proto`. O Maven gera as classes Java durante a compilação.

## Requisitos e decisões

- **Capacidade:** `ReentrantLock` protege capacidade e ocupação. O lugar é reservado antes do débito; reservas pendentes também ocupam lugar.
- **Saldo não negativo:** o serviço de Contas verifica e altera o saldo dentro da mesma secção crítica.
- **Idempotência:** cada débito/crédito tem `operacao_id`; cada marcação tem `pedido_id`. Os resultados dos movimentos são guardados no serviço de Contas e repetidos sem voltar a alterar o saldo.
- **Débito sem marcação:** Marcações só pede o débito depois de reservar um lugar. Se a chamada a Contas terminar por timeout, o lugar fica `PENDENTE` e não é libertado: a resposta pode ter-se perdido depois de o débito ter sido aplicado. O cliente deve repetir o mesmo `pedido_id`.
- **Cancelamento:** o reembolso é idempotente. O lugar só é libertado depois de Contas confirmar o crédito.
- **Lista de espera:** uma chamada `Marcar` pode ficar bloqueada até surgir um lugar ou expirar o prazo. O cancelamento sinaliza a condição; a chamada que estava à espera reserva o lugar e executa o débito antes de responder.
- **Concorrência:** os locks protegem apenas o estado local de cada serviço. As chamadas gRPC a outros serviços são feitas sem manter o lock local.

> **Limitação:** como o enunciado exige estado em memória e esta versão não usa replicação nem armazenamento durável, a terminação abrupta de um processo perde o estado que esse processo mantinha. A implementação trata timeouts e repetição de pedidos sem duplicar movimentos, mas não recupera dados após perda total da memória de um serviço. A tolerância a falhas de componentes é uma funcionalidade avançada opcional e não está incluída nesta primeira versão.

## Requisitos

- JDK 17 instalado e `java`/`javac` no PATH.
- Maven instalado e `mvn` no PATH.
- A primeira compilação necessita de acesso à Internet para descarregar dependências.

## Compilar no Windows

Na pasta raiz:

```bat
mvn clean compile
```

## Arrancar os serviços

Abrir quatro terminais na pasta do projeto e executar pela ordem indicada:

```bat
mvn exec:java -Dexec.mainClass=uminho.sd.RegistoServer
mvn exec:java -Dexec.mainClass=uminho.sd.EmentasServer
mvn exec:java -Dexec.mainClass=uminho.sd.ContasServer
mvn exec:java -Dexec.mainClass=uminho.sd.MarcacoesServer
```

O registo tem de arrancar primeiro. Ementas e Contas registam-se no arranque. Marcações descobre Ementas e Contas no registo e regista-se também.

Para indicar outro endereço do registo e outra porta do próprio serviço:

```bat
mvn exec:java -Dexec.mainClass=uminho.sd.EmentasServer -Dexec.args="localhost:50051 51052"
```

Também existe `scripts/iniciar.bat`, que abre os quatro processos em janelas separadas.

## Preparar dados de demonstração

Os valores monetários são indicados em **cêntimos** (450 significa 4,50 €). A data usa `AAAA-MM-DD`. Os comandos do cliente recebem primeiro o endereço do registo:

```bat
mvn exec:java -Dexec.mainClass=uminho.sd.Cliente -Dexec.args="servicos localhost:50051"
mvn exec:java -Dexec.mainClass=uminho.sd.Cliente -Dexec.args="criar-conta localhost:50051 ana 2000"
mvn exec:java -Dexec.mainClass=uminho.sd.Cliente -Dexec.args="ementa localhost:50051 Gualtar 2027-01-05 almoco 450"
mvn exec:java -Dexec.mainClass=uminho.sd.Cliente -Dexec.args="capacidade localhost:50051 Gualtar 2027-01-05 almoco 2"
```

## Marcar, consultar e cancelar

```bat
mvn exec:java -Dexec.mainClass=uminho.sd.Cliente -Dexec.args="marcar localhost:50051 pedido-001 ana Gualtar 2027-01-05 almoco"
mvn exec:java -Dexec.mainClass=uminho.sd.Cliente -Dexec.args="listar localhost:50051 Gualtar 2027-01-05 almoco"
mvn exec:java -Dexec.mainClass=uminho.sd.Cliente -Dexec.args="cancelar localhost:50051 pedido-001"
mvn exec:java -Dexec.mainClass=uminho.sd.Cliente -Dexec.args="saldo localhost:50051 ana"
```

Para esperar até 30 segundos por um lugar, acrescentar `30` no fim do comando `marcar`. O pedido fica bloqueado durante a espera. Quando outra marcação é cancelada, o pedido em espera tenta concluir a marcação e o débito antes de devolver a resposta.

## Gerador de carga

O gerador cria uma ementa e capacidade próprias para o ensaio, cria uma conta por cliente e lança pedidos em paralelo. No fim verifica capacidade, saldos não negativos, correspondência entre débitos e marcações confirmadas e repetição do mesmo pedido.

```bat
mvn exec:java -Dexec.mainClass=uminho.sd.Carga -Dexec.args="localhost:50051 CantinaTeste 2027-01-05 almoco 10 50 2000 450"
```

Argumentos: `registo cantina dia refeicao capacidade numero_clientes saldo_inicial_centimos preco_centimos`. Existe também `scripts/testar-carga.bat`.

## Estrutura

```text
src/main/java/uminho/sd/
  RegistoServer.java
  EmentasServer.java
  ContasServer.java
  MarcacoesServer.java
  Cliente.java
  Carga.java
  Util.java
src/main/proto/
  registo.proto
  ementas.proto
  contas.proto
  marcacoes.proto
```
