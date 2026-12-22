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

Cada serviço mantém o seu estado na sua própria memória. Não existem mapas, ficheiros ou bases de dados partilhados. A descoberta é feita pelo serviço de registo; o único endereço conhecido por omissão pelos processos é o do registo (`localhost:50051`).

Os contratos gRPC estão em `src/main/proto`. O Maven gera as classes Java durante a compilação.

## Requisitos e decisões

- **Capacidade:** `ReentrantLock` protege capacidade e ocupação. O lugar é reservado antes do débito; reservas pendentes também ocupam lugar.
- **Saldo não negativo:** o serviço de Contas verifica e altera o saldo dentro da mesma secção crítica.
- **Idempotência:** cada débito/crédito tem `operacao_id`; cada marcação tem `pedido_id`. Os resultados dos movimentos são guardados no serviço de Contas e repetidos sem voltar a alterar o saldo.
- **Débito sem marcação:** Marcações só pede o débito depois de reservar um lugar. Se a chamada a Contas terminar por timeout, o lugar fica `PENDENTE` e não é libertado: a resposta pode ter-se perdido depois de o débito ter sido aplicado. O cliente deve repetir o mesmo `pedido_id`.
- **Cancelamento:** o reembolso é idempotente. O lugar só é libertado depois de Contas confirmar o crédito.
- **Lista de espera:** uma chamada `Marcar` pode ficar bloqueada até surgir um lugar ou expirar o prazo. O cancelamento sinaliza a condição; a chamada que estava à espera reserva o lugar e executa o débito antes de responder.
- **Concorrência:** os locks protegem apenas o estado local de cada serviço. As chamadas gRPC a outros serviços são feitas sem manter o lock local.

> **Limitação:** como o enunciado exige estado em memória e esta versão não usa replicação nem armazenamento durável, a terminação abrupta de um processo perde o estado que esse processo mantinha. Esta versão trata alguns timeouts e repetições sem duplicar movimentos, mas não recupera dados após perda total da memória de um serviço. A tolerância a falhas de componentes é uma funcionalidade avançada opcional e não está incluída nesta primeira versão.

## Requisitos

- JDK 17 instalado.
- Maven instalado.
- IntelliJ IDEA com o projeto aberto como projeto Maven.
- A primeira compilação necessita de acesso à Internet para descarregar dependências.

## Compilar

No terminal integrado do IntelliJ, na pasta raiz do projeto:

```powershell
mvn clean compile
```

O Maven gera as classes Java dos ficheiros `.proto` e compila o projeto. Espera por `BUILD SUCCESS` antes de iniciar os servidores.

## Arrancar os serviços

Abre **quatro separadores de terminal** no IntelliJ. Executa um comando em cada terminal, pela ordem indicada. Mantém os quatro terminais abertos.

Terminal 1 — Registo:

```powershell
mvn exec:java "-Dexec.mainClass=uminho.sd.RegistoServer"
```

Terminal 2 — Ementas:

```powershell
mvn exec:java "-Dexec.mainClass=uminho.sd.EmentasServer"
```

Terminal 3 — Contas:

```powershell
mvn exec:java "-Dexec.mainClass=uminho.sd.ContasServer"
```

Terminal 4 — Marcações:

```powershell
mvn exec:java "-Dexec.mainClass=uminho.sd.MarcacoesServer"
```

O registo tem de arrancar primeiro. Ementas e Contas registam-se no arranque. Marcações descobre Ementas e Contas no registo e regista-se também.

## Comandos do cliente

Abre um quinto terminal. Os valores monetários são indicados em **cêntimos** (450 significa 4,50 €). A data usa `AAAA-MM-DD`.

Listar os serviços registados:

```powershell
mvn exec:java "-Dexec.mainClass=uminho.sd.Cliente" "-Dexec.args=servicos localhost:50051"
```

Criar conta para a Ana com 20,00 €:

```powershell
mvn exec:java "-Dexec.mainClass=uminho.sd.Cliente" "-Dexec.args=criar-conta localhost:50051 ana 2000"
```

Adicionar almoço na cantina de Gualtar, por 4,50 €:

```powershell
mvn exec:java "-Dexec.mainClass=uminho.sd.Cliente" "-Dexec.args=ementa localhost:50051 Gualtar 2027-01-05 almoco 450"
```

Definir dois lugares:

```powershell
mvn exec:java "-Dexec.mainClass=uminho.sd.Cliente" "-Dexec.args=capacidade localhost:50051 Gualtar 2027-01-05 almoco 2"
```

Criar uma marcação (o identificador do pedido também identifica a marcação):

```powershell
mvn exec:java "-Dexec.mainClass=uminho.sd.Cliente" "-Dexec.args=marcar localhost:50051 pedido-001 ana Gualtar 2027-01-05 almoco"
```

Listar marcações:

```powershell
mvn exec:java "-Dexec.mainClass=uminho.sd.Cliente" "-Dexec.args=listar localhost:50051 Gualtar 2027-01-05 almoco"
```

Consultar saldo:

```powershell
mvn exec:java "-Dexec.mainClass=uminho.sd.Cliente" "-Dexec.args=saldo localhost:50051 ana"
```

Cancelar a marcação `pedido-001`:

```powershell
mvn exec:java "-Dexec.mainClass=uminho.sd.Cliente" "-Dexec.args=cancelar localhost:50051 pedido-001"
```

Para esperar até 30 segundos por um lugar, acrescenta `30` no fim do comando `marcar`. O pedido fica bloqueado durante a espera. Quando outra marcação é cancelada, o pedido em espera tenta concluir a marcação e o débito antes de devolver a resposta.

## Gerador de carga

O gerador cria uma ementa e capacidade próprias para o ensaio, cria uma conta por cliente e lança pedidos em paralelo. No fim verifica capacidade, saldos não negativos, correspondência entre débitos e marcações confirmadas e repetição do mesmo pedido.

```powershell
mvn exec:java "-Dexec.mainClass=uminho.sd.Carga" "-Dexec.args=localhost:50051 CantinaTeste 2027-01-05 almoco 10 50 2000 450"
```

Argumentos: `registo cantina dia refeicao capacidade numero_clientes saldo_inicial_centimos preco_centimos`.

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
